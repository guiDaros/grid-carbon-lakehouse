"""ENTSO-E client (specs/003, T3): respx, a fake token, a fake clock. No network, no real sleep.

The bodies are hand-built: they prove our code, not ENTSO-E's format (the T4 recorder does).
"""

import base64
import io
import json
import traceback
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from urllib.parse import quote

import httpx
import pytest
import respx
from pydantic import SecretStr

from gridcarbon.logging import configure_logging
from gridcarbon.sources.entsoe.client import (
    EntsoeClient,
    EntsoeError,
    TokenEchoError,
    route_label,
)
from gridcarbon.sources.entsoe.config import DATASETS, ZONES
from gridcarbon.windows import TimeWindow

# `/`, `+` and `=` make the percent-encoded form differ from the raw one.
FAKE_TOKEN = "fake/entsoe+token=000000"  # noqa: S105 - a test value
DATASET = DATASETS[0]
ZONE = ZONES[0]
LABEL = "actual_load/DE-LU"
CHUNK = TimeWindow(datetime(2026, 12, 1, tzinfo=UTC), datetime(2026, 12, 8, tzinfo=UTC))
DATA = b"<GL_MarketDocument><TimeSeries/></GL_MarketDocument>"
# Hand-built; the 200 + 999 shape was observed on 2026-12-16 (D-30). HTTP 400 + 999 was not.
NO_DATA = (
    b"<Acknowledgement_MarketDocument><Reason><code>999</code></Reason>"
    b"</Acknowledgement_MarketDocument>"
)

Effect = httpx.Response | Callable[[httpx.Request], httpx.Response]


class FakeTime:
    """A clock that moves only when something sleeps."""

    def __init__(self) -> None:
        self.now = 1000.0
        self.sleeps: list[float] = []

    def clock(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


class Entsoe:
    """The mocked endpoint: the requests it received and when each one started."""

    def __init__(self, router: respx.MockRouter, time: FakeTime) -> None:
        self.route = router.get(host="web-api.tp.entsoe.eu", path="/api")
        self.time = time
        self.requests: list[httpx.Request] = []
        self.starts: list[float] = []

    def answer(self, *effects: Effect) -> None:
        """Answer successive requests with `effects`; one request too many fails the test."""
        remaining = iter(effects)

        def side_effect(request: httpx.Request) -> httpx.Response:
            self.requests.append(request)
            self.starts.append(self.time.now)
            effect = next(remaining)
            return effect if isinstance(effect, httpx.Response) else effect(request)

        self.route.mock(side_effect=side_effect)


def raising(error: type[Exception]) -> Callable[[httpx.Request], httpx.Response]:
    """Fail with a message that quotes the URL, token included, as httpx errors can."""

    def side_effect(request: httpx.Request) -> httpx.Response:
        raise error(f"failed for {request.url} with {FAKE_TOKEN}")

    return side_effect


@pytest.fixture
def time() -> FakeTime:
    return FakeTime()


@pytest.fixture
def entsoe(time: FakeTime) -> Iterator[Entsoe]:
    with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        yield Entsoe(router, time)


@pytest.fixture
def client(time: FakeTime) -> Iterator[EntsoeClient]:
    with httpx.Client() as http:
        yield EntsoeClient(http, SecretStr(FAKE_TOKEN), clock=time.clock, sleep=time.sleep)


@pytest.fixture
def logs() -> io.StringIO:
    """All logging, at DEBUG, into a buffer (global state is restored by `conftest.py`)."""
    buffer = io.StringIO()
    configure_logging(level="DEBUG", stream=buffer)
    return buffer


def fetch(client: EntsoeClient) -> bytes:
    return client.fetch_chunk(DATASET, ZONE, CHUNK)


def failure_of(client: EntsoeClient) -> EntsoeError:
    with pytest.raises(EntsoeError) as caught:
        fetch(client)
    return caught.value


def assert_no_secret(error: EntsoeError, logs: io.StringIO) -> None:
    """The token, the URL and the parameter name are nowhere in logs, error or its chain."""
    texts = [logs.getvalue(), str(error), repr(error), repr(vars(error))]
    texts.append("".join(traceback.format_exception(error)))
    for text in texts:
        for form in (FAKE_TOKEN, quote(FAKE_TOKEN, safe="")):
            assert form not in text
        assert "securityToken" not in text
        assert "web-api.tp.entsoe.eu" not in text
        assert "periodStart" not in text
    assert error.__cause__ is None
    assert error.__context__ is None


# --- request and success ------------------------------------------------------


def test_the_token_is_added_to_the_request_only(client: EntsoeClient, entsoe: Entsoe) -> None:
    entsoe.answer(httpx.Response(200, content=DATA))

    assert fetch(client) == DATA
    (request,) = entsoe.requests
    items = request.url.params.multi_items()
    assert items[-1] == ("securityToken", FAKE_TOKEN)
    assert ("documentType", "A65") in items
    assert ("periodStart", "202612010000") in items
    assert ("periodEnd", "202612080000") in items
    assert all(name != "securityToken" for name, _ in items[:-1])


def test_a_data_body_is_returned_as_received(client: EntsoeClient, entsoe: Entsoe) -> None:
    body = b"\xef\xbb\xbf<?xml version='1.0'?>\r\n<GL_MarketDocument/>  \n"
    entsoe.answer(httpx.Response(200, content=body))

    assert fetch(client) == body


def test_a_no_data_acknowledgement_is_a_normal_200_body(
    client: EntsoeClient, entsoe: Entsoe
) -> None:
    entsoe.answer(httpx.Response(200, content=NO_DATA))

    assert fetch(client) == NO_DATA
    assert len(entsoe.requests) == 1


def test_one_request_per_call(client: EntsoeClient, entsoe: Entsoe) -> None:
    entsoe.answer(httpx.Response(200, content=DATA))

    fetch(client)

    assert len(entsoe.requests) == 1


def test_the_label_names_dataset_and_zone() -> None:
    assert route_label(DATASET, ZONE) == LABEL


def test_a_token_too_short_to_search_for_is_refused() -> None:
    with httpx.Client() as http, pytest.raises(ValueError, match="shorter than"):
        EntsoeClient(http, SecretStr("short"))


def test_the_request_has_a_timeout_and_follows_no_redirect(time: FakeTime, entsoe: Entsoe) -> None:
    entsoe.answer(httpx.Response(302, headers={"Location": "https://example.invalid/"}))

    with httpx.Client(follow_redirects=True, timeout=1) as http:
        client = EntsoeClient(http, SecretStr(FAKE_TOKEN), clock=time.clock, sleep=time.sleep)
        assert failure_of(client).status_code == 302

    (request,) = entsoe.requests
    assert request.extensions["timeout"] == dict.fromkeys(("connect", "read", "write", "pool"), 30)
    assert time.sleeps == []


# --- failures that are never "no data" (AC-40, AC-22) -------------------------


def test_http_400_with_code_999_is_a_failed_request(
    client: EntsoeClient, entsoe: Entsoe, time: FakeTime, logs: io.StringIO
) -> None:
    # The same body that is "no data" with HTTP 200 (AC-40).
    entsoe.answer(httpx.Response(400, content=NO_DATA))

    error = failure_of(client)

    assert error.status_code == 400
    assert str(error) == f"ENTSO-E {LABEL}: unexpected status (HTTP 400)"
    assert "999" not in str(error)
    assert len(entsoe.requests) == 1
    assert time.sleeps == []
    assert_no_secret(error, logs)


def test_http_401_fails_without_a_retry(
    client: EntsoeClient, entsoe: Entsoe, time: FakeTime, logs: io.StringIO
) -> None:
    entsoe.answer(httpx.Response(401, text="Unauthorized details"))

    error = failure_of(client)

    assert error.status_code == 401
    assert str(error) == f"ENTSO-E {LABEL}: rejected (HTTP 401)"
    assert "details" not in str(error)
    assert len(entsoe.requests) == 1
    assert time.sleeps == []
    assert_no_secret(error, logs)


@pytest.mark.parametrize("status", [204, 301, 403, 404, 422, 501, 505])
def test_any_other_status_fails_without_a_retry(
    client: EntsoeClient, entsoe: Entsoe, time: FakeTime, status: int
) -> None:
    entsoe.answer(httpx.Response(status, content=DATA))

    assert failure_of(client).status_code == status
    assert len(entsoe.requests) == 1
    assert time.sleeps == []


# --- retry (NFR-2, AC-22) -----------------------------------------------------


def test_429_then_200_succeeds(client: EntsoeClient, entsoe: Entsoe, time: FakeTime) -> None:
    entsoe.answer(httpx.Response(429), httpx.Response(200, content=DATA))

    assert fetch(client) == DATA
    assert len(entsoe.requests) == 2
    (wait,) = time.sleeps
    assert 1 <= wait <= 2


@pytest.mark.parametrize("status", [500, 502, 503, 504])
def test_a_server_error_then_200_succeeds(
    client: EntsoeClient, entsoe: Entsoe, status: int
) -> None:
    entsoe.answer(httpx.Response(status), httpx.Response(200, content=DATA))

    assert fetch(client) == DATA


@pytest.mark.parametrize("error", [httpx.ConnectTimeout, httpx.ReadTimeout, httpx.ConnectError])
def test_a_timeout_or_connection_error_then_200_succeeds(
    client: EntsoeClient, entsoe: Entsoe, error: type[Exception]
) -> None:
    entsoe.answer(raising(error), httpx.Response(200, content=DATA))

    assert fetch(client) == DATA


def test_exhausted_5xx_fails_after_five_attempts(
    client: EntsoeClient, entsoe: Entsoe, time: FakeTime, logs: io.StringIO
) -> None:
    entsoe.answer(*[httpx.Response(503, text="unavailable")] * 5)

    error = failure_of(client)

    assert str(error) == f"ENTSO-E {LABEL}: server error (HTTP 503)"
    assert len(entsoe.requests) == 5
    assert len(time.sleeps) == 4
    assert_no_secret(error, logs)


def test_exhausted_429_fails_without_a_sixth_request(client: EntsoeClient, entsoe: Entsoe) -> None:
    entsoe.answer(*[httpx.Response(429)] * 5)

    error = failure_of(client)

    assert error.status_code == 429
    assert len(entsoe.requests) == 5


def test_599_then_200_succeeds(client: EntsoeClient, entsoe: Entsoe, time: FakeTime) -> None:
    entsoe.answer(httpx.Response(599), httpx.Response(200, content=DATA))

    assert fetch(client) == DATA
    assert len(entsoe.requests) == 2
    (wait,) = time.sleeps
    assert 1 <= wait <= 2


def test_exhausted_599_fails_after_five_attempts(
    client: EntsoeClient, entsoe: Entsoe, time: FakeTime, logs: io.StringIO
) -> None:
    entsoe.answer(*[httpx.Response(599, text="unavailable")] * 5)

    error = failure_of(client)

    assert error.status_code == 599
    assert str(error) == f"ENTSO-E {LABEL}: server error (HTTP 599)"
    assert len(entsoe.requests) == 5
    assert len(time.sleeps) == 4
    assert_no_secret(error, logs)


def test_the_retry_after_of_a_599_is_capped_too(
    client: EntsoeClient, entsoe: Entsoe, time: FakeTime
) -> None:
    entsoe.answer(
        httpx.Response(599, headers={"Retry-After": "3600"}), httpx.Response(200, content=DATA)
    )

    fetch(client)

    assert time.sleeps == [60.0]


@pytest.mark.parametrize(("header", "wait"), [("7", 7.0), ("3600", 60.0)])
def test_retry_after_is_honoured_and_capped_at_60_seconds(
    client: EntsoeClient, entsoe: Entsoe, time: FakeTime, header: str, wait: float
) -> None:
    entsoe.answer(
        httpx.Response(429, headers={"Retry-After": header}), httpx.Response(200, content=DATA)
    )

    fetch(client)

    assert time.sleeps == [wait]


def test_exhausted_connection_errors_leak_nothing(
    client: EntsoeClient, entsoe: Entsoe, logs: io.StringIO
) -> None:
    entsoe.answer(*[raising(httpx.ConnectError)] * 5)

    error = failure_of(client)

    assert str(error) == f"ENTSO-E {LABEL}: request failed (ConnectError)"
    assert_no_secret(error, logs)


# --- throttle (NFR-1, AC-21) --------------------------------------------------


def test_a_burst_of_requests_starts_at_most_once_per_second(
    client: EntsoeClient, entsoe: Entsoe
) -> None:
    entsoe.answer(*[httpx.Response(200, content=DATA)] * 4)

    for _ in range(4):
        fetch(client)

    assert entsoe.starts == [1000.0, 1001.0, 1002.0, 1003.0]


def test_retries_are_throttled_too(client: EntsoeClient, entsoe: Entsoe) -> None:
    # `Retry-After: 0` removes the backoff, so only the throttle separates the attempts.
    no_wait = httpx.Response(429, headers={"Retry-After": "0"})
    entsoe.answer(no_wait, no_wait, httpx.Response(200, content=DATA))

    fetch(client)

    assert entsoe.starts == [1000.0, 1001.0, 1002.0]


def test_the_throttle_waits_only_for_the_rest_of_the_second(
    client: EntsoeClient, entsoe: Entsoe, time: FakeTime
) -> None:
    entsoe.answer(*[httpx.Response(200, content=DATA)] * 2)

    fetch(client)
    time.now += 0.25
    fetch(client)

    assert time.sleeps == [0.75]


# --- echoed token (D-12, AC-24) -----------------------------------------------


def echoes() -> dict[str, bytes]:
    raw = FAKE_TOKEN.encode()
    return {
        "raw": b"<GL_MarketDocument><note>" + raw + b"</note></GL_MarketDocument>",
        "percent-encoded": b"securityToken=" + quote(FAKE_TOKEN, safe="").encode(),
        "base64": b"<a>" + base64.b64encode(b"xx" + raw + b"yy") + b"</a>",
    }


@pytest.mark.parametrize("form", list(echoes()))
@pytest.mark.parametrize("status", [200, 400, 503])
def test_an_echoed_token_aborts_whatever_the_status(
    client: EntsoeClient, entsoe: Entsoe, logs: io.StringIO, form: str, status: int
) -> None:
    entsoe.answer(httpx.Response(status, content=echoes()[form]))

    error = failure_of(client)

    assert isinstance(error, TokenEchoError)
    assert error.status_code == status
    assert len(entsoe.requests) == 1
    assert echoes()[form].decode() not in "".join(traceback.format_exception(error))
    assert_no_secret(error, logs)


def test_an_echo_in_a_400_acknowledgement_is_an_echo_not_a_failed_request(
    client: EntsoeClient, entsoe: Entsoe
) -> None:
    body = NO_DATA.replace(b"</Reason>", b"<text>" + FAKE_TOKEN.encode() + b"</text></Reason>")
    entsoe.answer(httpx.Response(400, content=body))

    with pytest.raises(TokenEchoError):
        fetch(client)


def test_an_echo_on_a_later_attempt_aborts(client: EntsoeClient, entsoe: Entsoe) -> None:
    entsoe.answer(httpx.Response(503), httpx.Response(200, content=echoes()["raw"]))

    with pytest.raises(TokenEchoError):
        fetch(client)


# --- logs (NFR-3, NFR-4, AC-23) -----------------------------------------------


def test_retries_are_logged_with_safe_fields_only(
    client: EntsoeClient, entsoe: Entsoe, logs: io.StringIO
) -> None:
    entsoe.answer(
        raising(httpx.ConnectError),
        httpx.Response(429, text=f"body with {FAKE_TOKEN[:6]}"),
        httpx.Response(200, content=DATA),
    )

    fetch(client)

    first, second = [json.loads(line) for line in logs.getvalue().splitlines()]
    assert first["event"] == second["event"] == "entsoe request retry"
    assert (first["route"], first["attempt"], first["error_type"]) == (LABEL, 1, "ConnectError")
    assert (second["attempt"], second["status_code"]) == (2, 429)
    for text in (logs.getvalue(),):
        assert FAKE_TOKEN not in text
        assert "securityToken" not in text
        assert "web-api.tp.entsoe.eu" not in text
        assert "periodStart" not in text
        assert "body with" not in text
