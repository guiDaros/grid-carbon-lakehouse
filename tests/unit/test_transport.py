"""Shared HTTP core: what a source may configure (specs/003, T1b).

The retry, status and redirect rules are covered through `EiaClient` in `test_eia_client.py`;
these tests cover only the parameters the core adds: key parameter, throttle interval, error
classes and log names.
"""

import io
import itertools
import json
from collections.abc import Iterator

import httpx
import pytest
import respx
from pydantic import SecretStr

from gridcarbon.logging import configure_logging
from gridcarbon.sources.transport import SourceClient

KEY = "fake/token+key=000000"
URL = "https://example.test/api"
PARAMS = (("documentType", "A75"),)


class OtherError(Exception):
    def __init__(
        self,
        reason: str,
        *,
        route: str,
        status_code: int | None = None,
        error_type: str | None = None,
    ) -> None:
        super().__init__(f"OTHER {route}: {reason}")
        self.status_code = status_code
        self.error_type = error_type


class OtherEchoError(OtherError):
    pass


class FakeTime:
    def __init__(self) -> None:
        self.now = 1000.0
        self.sleeps: list[float] = []

    def clock(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


@pytest.fixture
def time() -> FakeTime:
    return FakeTime()


@pytest.fixture
def router() -> Iterator[respx.MockRouter]:
    with respx.mock(assert_all_mocked=True, assert_all_called=False) as mock:
        yield mock


@pytest.fixture
def logs() -> io.StringIO:

    buffer = io.StringIO()
    configure_logging(level="DEBUG", stream=buffer)
    return buffer


def make(time: FakeTime, *, min_interval: float = 2.5) -> Iterator[SourceClient]:
    with httpx.Client() as http:
        yield SourceClient(
            http,
            SecretStr(KEY),
            key_param="securityToken",
            min_interval=min_interval,
            error=OtherError,
            echo_error=OtherEchoError,
            logger_name="gridcarbon.other",
            retry_event="other request retry",
            clock=time.clock,
            sleep=time.sleep,
        )


@pytest.fixture
def client(time: FakeTime) -> Iterator[SourceClient]:
    yield from make(time)


def test_the_key_is_sent_under_the_configured_parameter(
    client: SourceClient, router: respx.MockRouter
) -> None:
    route = router.get(URL).mock(return_value=httpx.Response(200, content=b"<ok/>"))

    assert client.fetch("A75/DE", URL, PARAMS) == b"<ok/>"

    sent = route.calls.last.request.url.params
    assert sent["securityToken"] == KEY
    assert "api_key" not in sent
    assert sent["documentType"] == "A75"


def test_the_throttle_interval_is_honoured_and_covers_retries(
    client: SourceClient, router: respx.MockRouter, time: FakeTime
) -> None:
    starts: list[float] = []
    answers = iter([503, 200, 200])

    def answer(request: httpx.Request) -> httpx.Response:
        starts.append(time.now)
        return httpx.Response(next(answers), content=b"x")

    router.get(URL).mock(side_effect=answer)

    client.fetch("A75/DE", URL, PARAMS)  # one retry
    client.fetch("A75/DE", URL, PARAMS)

    assert len(starts) == 3
    assert all(later - earlier >= 2.5 for earlier, later in itertools.pairwise(starts))


def test_a_different_interval_changes_the_wait(time: FakeTime, router: respx.MockRouter) -> None:
    router.get(URL).mock(return_value=httpx.Response(200, content=b"x"))
    for client in make(time, min_interval=7.0):
        client.fetch("A75/DE", URL, PARAMS)
        client.fetch("A75/DE", URL, PARAMS)

    assert time.sleeps == [7.0]


def test_the_key_echoed_in_any_response_raises_the_echo_class(
    client: SourceClient, router: respx.MockRouter, logs: io.StringIO
) -> None:
    router.get(URL).mock(return_value=httpx.Response(500, text=f"oops {KEY}"))

    with pytest.raises(OtherEchoError) as caught:
        client.fetch("A75/DE", URL, PARAMS)

    assert KEY not in str(caught.value)
    assert caught.value.status_code == 500
    assert KEY not in logs.getvalue()


def test_failures_use_the_configured_error_class_and_log_names(
    client: SourceClient, router: respx.MockRouter, logs: io.StringIO
) -> None:
    router.get(URL).mock(return_value=httpx.Response(404))

    with pytest.raises(OtherError) as caught:
        client.fetch("A75/DE", URL, PARAMS)
    assert not isinstance(caught.value, OtherEchoError)
    assert str(caught.value).startswith("OTHER A75/DE: ")

    router.get(URL).mock(side_effect=[httpx.Response(503), httpx.Response(200, content=b"x")])
    client.fetch("A75/DE", URL, PARAMS)

    line = json.loads(logs.getvalue().splitlines()[0])
    assert (line["event"], line["logger"]) == ("other request retry", "gridcarbon.other")
    assert line["route"] == "A75/DE"
    assert KEY not in logs.getvalue()
    assert "example.test" not in logs.getvalue()


def test_599_is_not_retried_unless_a_source_asks_for_it(
    client: SourceClient, router: respx.MockRouter
) -> None:
    # Only ENTSO-E adds it (specs/006, D-40).
    route = router.get(URL).mock(return_value=httpx.Response(599))

    with pytest.raises(OtherError):
        client.fetch("A75/DE", URL, PARAMS)

    assert route.call_count == 1
