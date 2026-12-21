"""Open-Meteo client over the keyless core (specs/004, T3, NFR-1 to NFR-3, AC-21, AC-22)."""

import io
import itertools
import json
from collections.abc import Iterator
from datetime import UTC, datetime

import httpx
import pytest
import respx

from gridcarbon.coverage import Mode
from gridcarbon.logging import configure_logging
from gridcarbon.sources.openmeteo.client import OpenMeteoClient, OpenMeteoError
from gridcarbon.sources.openmeteo.config import FORECAST_URL, HISTORICAL_FORECAST_URL, ZONES
from gridcarbon.sources.openmeteo.requests import request_params
from gridcarbon.sources.transport import MAX_ATTEMPTS
from gridcarbon.windows import TimeWindow

CHUNK = TimeWindow(datetime(2026, 12, 1, tzinfo=UTC), datetime(2026, 12, 2, tzinfo=UTC))
REASON = "Cannot initialize SomeVariable from invalid String value"


class FakeTime:
    def __init__(self) -> None:
        self.now = 1000.0

    def clock(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


@pytest.fixture
def time() -> FakeTime:
    return FakeTime()


@pytest.fixture
def client(time: FakeTime) -> Iterator[OpenMeteoClient]:
    with httpx.Client() as http:
        yield OpenMeteoClient(http, clock=time.clock, sleep=time.sleep)


@pytest.fixture
def router() -> Iterator[respx.MockRouter]:
    with respx.mock(assert_all_mocked=True, assert_all_called=False) as mock:
        yield mock


@pytest.mark.parametrize(
    ("mode", "url"), [(Mode.REGULAR, FORECAST_URL), (Mode.BACKFILL, HISTORICAL_FORECAST_URL)]
)
def test_the_body_is_returned_as_received_and_no_key_is_sent(
    client: OpenMeteoClient, router: respx.MockRouter, mode: Mode, url: str
) -> None:
    body = b'{ "a" : 1 }\n'
    route = router.get(url__startswith=url).mock(return_value=httpx.Response(200, content=body))

    assert client.fetch_chunk(mode, ZONES[0], CHUNK) == body

    sent = tuple(route.calls.last.request.url.params.multi_items())
    assert sent == request_params(ZONES[0], CHUNK)


def test_request_starts_are_one_second_apart_retries_included(
    client: OpenMeteoClient, router: respx.MockRouter, time: FakeTime
) -> None:
    starts: list[float] = []
    answers = iter([503, 200, 200])

    def answer(request: httpx.Request) -> httpx.Response:
        starts.append(time.now)
        return httpx.Response(next(answers), content=b"{}")

    router.get(url__startswith=FORECAST_URL).mock(side_effect=answer)

    for zone in ZONES[:2]:
        client.fetch_chunk(Mode.REGULAR, zone, CHUNK)

    assert len(starts) == 3
    assert all(later - earlier >= 1.0 for earlier, later in itertools.pairwise(starts))


def test_a_400_is_not_retried_and_quotes_neither_url_nor_reason(
    client: OpenMeteoClient, router: respx.MockRouter
) -> None:
    route = router.get(url__startswith=FORECAST_URL).mock(
        return_value=httpx.Response(400, json={"error": True, "reason": REASON})
    )
    stream = io.StringIO()
    configure_logging("DEBUG", stream)

    with pytest.raises(OpenMeteoError) as caught:
        client.fetch_chunk(Mode.REGULAR, ZONES[2], CHUNK)

    assert route.call_count == 1
    assert caught.value.status_code == 400
    assert str(caught.value).startswith("Open-Meteo weather_hourly/DE-LU: ")
    for text in (str(caught.value), stream.getvalue()):
        assert REASON not in text
        assert "open-meteo.com" not in text


def test_a_transport_error_quoting_the_url_stays_out_of_logs_and_errors(
    client: OpenMeteoClient, router: respx.MockRouter
) -> None:
    def fail(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError(f"cannot connect to {request.url}", request=request)

    route = router.get(url__startswith=FORECAST_URL).mock(side_effect=fail)
    stream = io.StringIO()
    configure_logging("DEBUG", stream)

    with pytest.raises(OpenMeteoError) as caught:
        client.fetch_chunk(Mode.REGULAR, ZONES[3], CHUNK)

    assert route.call_count == MAX_ATTEMPTS
    assert caught.value.error_type == "ConnectError"
    assert caught.value.__context__ is None
    retries = [json.loads(line) for line in stream.getvalue().splitlines()]
    assert [line["event"] for line in retries] == ["openmeteo request retry"] * (MAX_ATTEMPTS - 1)
    for text in (str(caught.value), stream.getvalue()):
        assert "open-meteo.com" not in text
