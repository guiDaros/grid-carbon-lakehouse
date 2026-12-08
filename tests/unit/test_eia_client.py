"""EIA client (specs/002, T5a): respx, a fake key, a fake clock. No network, no real sleep."""

import base64
import io
import json
import traceback
from collections.abc import Callable, Iterator
from pathlib import Path
from urllib.parse import quote

import httpx
import pytest
import respx
from pydantic import SecretStr

from gridcarbon.logging import configure_logging
from gridcarbon.sources.eia.client import EiaClient, EiaError, KeyEchoError
from gridcarbon.sources.eia.config import REGION_DATA
from gridcarbon.sources.eia.requests import Params

# `/`, `+` and `=` make the percent-encoded form differ from the raw one.
FAKE_KEY = "fake/eia+key=000000"
PARAMS: Params = (
    ("frequency", "hourly"),
    ("facets[respondent][]", "CISO"),
    ("facets[respondent][]", "ERCO"),
    ("offset", "0"),
)
BODY = b'{"response": {"total": "0", "data": []}}'
FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "eia"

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


class Eia:
    """The mocked route: the requests it received and when each one started."""

    def __init__(self, router: respx.MockRouter, time: FakeTime) -> None:
        self.route = router.get(host="api.eia.gov", path="/v2/electricity/rto/region-data/data/")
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
    """Fail with a message that quotes the URL, key included, as httpx errors can."""

    def side_effect(request: httpx.Request) -> httpx.Response:
        raise error(f"failed for {request.url} with {FAKE_KEY}")

    return side_effect


@pytest.fixture
def time() -> FakeTime:
    return FakeTime()


@pytest.fixture
def eia(time: FakeTime) -> Iterator[Eia]:
    with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        yield Eia(router, time)


@pytest.fixture
def client(time: FakeTime) -> Iterator[EiaClient]:
    with httpx.Client() as http:
        yield EiaClient(http, SecretStr(FAKE_KEY), clock=time.clock, sleep=time.sleep)


@pytest.fixture
def logs() -> io.StringIO:
    """All logging, at DEBUG, into a buffer (global state is restored by `conftest.py`)."""
    buffer = io.StringIO()
    configure_logging(level="DEBUG", stream=buffer)
    return buffer


def fetch(client: EiaClient) -> bytes:
    return client.fetch(REGION_DATA, PARAMS)


def failure_of(client: EiaClient) -> EiaError:
    with pytest.raises(EiaError) as caught:
        fetch(client)
    return caught.value


def assert_no_secret(error: EiaError, logs: io.StringIO) -> None:
    """The key is nowhere in the logs, the exception or anything chained to it."""
    texts = [logs.getvalue(), str(error), repr(error), repr(vars(error))]
    texts.append("".join(traceback.format_exception(error)))
    for text in texts:
        for form in (FAKE_KEY, quote(FAKE_KEY, safe="")):
            assert form not in text
        assert "api_key" not in text
        assert "api.eia.gov" not in text
    assert error.__cause__ is None
    assert error.__context__ is None


# --- request and success ------------------------------------------------------


def test_the_key_is_added_to_the_request_only(client: EiaClient, eia: Eia) -> None:
    eia.answer(httpx.Response(200, content=BODY))

    assert fetch(client) == BODY
    (request,) = eia.requests
    assert request.url.params.multi_items() == [*PARAMS, ("api_key", FAKE_KEY)]
    assert ("api_key", FAKE_KEY) not in PARAMS


def test_a_recorded_response_is_returned_byte_for_byte(client: EiaClient, eia: Eia) -> None:
    recorded = (FIXTURES / "region_data_realised_p1.json").read_bytes()
    eia.answer(httpx.Response(200, content=recorded))

    assert fetch(client) == recorded


def test_the_request_has_a_timeout_and_follows_no_redirect(time: FakeTime, eia: Eia) -> None:
    eia.answer(httpx.Response(302, headers={"Location": "https://example.invalid/"}))

    with httpx.Client(follow_redirects=True, timeout=1) as http:
        client = EiaClient(http, SecretStr(FAKE_KEY), clock=time.clock, sleep=time.sleep)
        assert failure_of(client).status_code == 302

    (request,) = eia.requests
    assert request.extensions["timeout"] == dict.fromkeys(("connect", "read", "write", "pool"), 30)


def test_a_key_too_short_to_search_for_is_refused() -> None:
    with httpx.Client() as http, pytest.raises(ValueError, match="shorter than"):
        EiaClient(http, SecretStr("short"))


# --- retry (AC-8, D-6) --------------------------------------------------------


@pytest.mark.parametrize("status", [429, 500, 502, 503, 504])
def test_a_retryable_status_then_200_succeeds(client: EiaClient, eia: Eia, status: int) -> None:
    eia.answer(httpx.Response(status), httpx.Response(200, content=BODY))

    assert fetch(client) == BODY
    assert len(eia.requests) == 2


@pytest.mark.parametrize(
    "error",
    [
        httpx.ConnectTimeout,
        httpx.ReadTimeout,
        httpx.WriteTimeout,
        httpx.PoolTimeout,
        httpx.ConnectError,
        httpx.ReadError,
        httpx.WriteError,
        httpx.RemoteProtocolError,
    ],
)
def test_a_timeout_or_connection_error_then_200_succeeds(
    client: EiaClient, eia: Eia, error: type[Exception]
) -> None:
    eia.answer(raising(error), httpx.Response(200, content=BODY))

    assert fetch(client) == BODY
    assert len(eia.requests) == 2


@pytest.mark.parametrize("status", [204, 301, 400, 401, 403, 404, 422, 501, 505])
def test_any_other_status_fails_without_a_retry(
    client: EiaClient, eia: Eia, time: FakeTime, logs: io.StringIO, status: int
) -> None:
    eia.answer(httpx.Response(status, text=f"details {status}"))

    error = failure_of(client)

    assert error.status_code == status
    assert f"HTTP {status}" in str(error)
    assert "details" not in str(error)
    assert len(eia.requests) == 1
    assert time.sleeps == []
    assert_no_secret(error, logs)


@pytest.mark.parametrize(
    "error", [httpx.LocalProtocolError, httpx.DecodingError, httpx.ProxyError, RuntimeError]
)
def test_any_other_error_fails_without_a_retry(
    client: EiaClient, eia: Eia, logs: io.StringIO, error: type[Exception]
) -> None:
    eia.answer(raising(error))

    failure = failure_of(client)

    assert failure.error_type == error.__name__
    assert failure.status_code is None
    assert len(eia.requests) == 1
    assert_no_secret(failure, logs)


def test_five_failed_attempts_fail_the_request(
    client: EiaClient, eia: Eia, logs: io.StringIO
) -> None:
    eia.answer(*[httpx.Response(503, text="unavailable")] * 5)

    error = failure_of(client)

    assert str(error) == "EIA region-data: server error (HTTP 503)"
    assert len(eia.requests) == 5
    assert_no_secret(error, logs)


def test_the_last_of_five_attempts_can_succeed(client: EiaClient, eia: Eia) -> None:
    eia.answer(*[httpx.Response(429)] * 4, httpx.Response(200, content=BODY))

    assert fetch(client) == BODY


def test_backoff_grows_exponentially_with_jitter(
    client: EiaClient, eia: Eia, time: FakeTime
) -> None:
    eia.answer(*[httpx.Response(500)] * 5)

    failure_of(client)

    # Four waits; the throttle adds no sleep, as each wait is at least 1 s.
    assert len(time.sleeps) == 4
    for wait, base in zip(time.sleeps, (1, 2, 4, 8), strict=True):
        assert base <= wait <= base + 1


@pytest.mark.parametrize(("header", "wait"), [("7", 7.0), ("60", 60.0), ("3600", 60.0)])
def test_retry_after_replaces_the_backoff_and_is_capped(
    client: EiaClient, eia: Eia, time: FakeTime, header: str, wait: float
) -> None:
    eia.answer(
        httpx.Response(429, headers={"Retry-After": header}), httpx.Response(200, content=BODY)
    )

    fetch(client)

    assert time.sleeps == [wait]


@pytest.mark.parametrize("header", ["", "-5", "1.5", "nan", "Wed, 21 Oct 2026 07:28:00 GMT"])
def test_a_retry_after_in_another_form_is_ignored(
    client: EiaClient, eia: Eia, time: FakeTime, header: str
) -> None:
    eia.answer(
        httpx.Response(429, headers={"Retry-After": header}), httpx.Response(200, content=BODY)
    )

    fetch(client)

    (wait,) = time.sleeps
    assert 1 <= wait <= 2


# --- throttle (AC-9, D-25) ----------------------------------------------------


def test_a_burst_of_requests_starts_at_most_once_per_second(client: EiaClient, eia: Eia) -> None:
    eia.answer(*[httpx.Response(200, content=BODY)] * 4)

    for _ in range(4):
        fetch(client)

    assert eia.starts == [1000.0, 1001.0, 1002.0, 1003.0]


def test_the_throttle_waits_only_for_the_rest_of_the_second(
    client: EiaClient, eia: Eia, time: FakeTime
) -> None:
    eia.answer(*[httpx.Response(200, content=BODY)] * 3)

    fetch(client)
    time.now += 0.25
    fetch(client)
    time.now += 5
    fetch(client)

    assert time.sleeps == [0.75]


def test_retries_are_throttled_too(client: EiaClient, eia: Eia, time: FakeTime) -> None:
    # `Retry-After: 0` removes the backoff, so only the throttle separates the attempts.
    no_wait = httpx.Response(429, headers={"Retry-After": "0"})
    eia.answer(no_wait, no_wait, httpx.Response(200, content=BODY))

    fetch(client)

    assert eia.starts == [1000.0, 1001.0, 1002.0]


# --- echoed key (AC-17, D-12, D-27) -------------------------------------------


def echoes() -> dict[str, bytes]:
    raw = FAKE_KEY.encode()
    return {
        "raw": b'{"request": "' + raw + b'"}',
        "percent-encoded": b"api_key=" + quote(FAKE_KEY, safe="").encode(),
        "base64": b'{"token": "' + base64.b64encode(b"xx" + raw + b"yy") + b'"}',
    }


@pytest.mark.parametrize("form", list(echoes()))
@pytest.mark.parametrize("status", [200, 400, 503])
def test_an_echoed_key_aborts_whatever_the_status(
    client: EiaClient, eia: Eia, logs: io.StringIO, form: str, status: int
) -> None:
    eia.answer(httpx.Response(status, content=echoes()[form]))

    error = failure_of(client)

    assert isinstance(error, KeyEchoError)
    assert error.status_code == status
    assert len(eia.requests) == 1
    assert echoes()[form].decode() not in "".join(traceback.format_exception(error))
    assert_no_secret(error, logs)


def test_an_echo_on_a_later_attempt_aborts(client: EiaClient, eia: Eia) -> None:
    eia.answer(httpx.Response(503), httpx.Response(200, content=echoes()["raw"]))

    with pytest.raises(KeyEchoError):
        fetch(client)


# --- key absent from logs (AC-10, NFR-3, NFR-4) -------------------------------


def test_retries_are_logged_without_url_or_key(
    client: EiaClient, eia: Eia, logs: io.StringIO
) -> None:
    eia.answer(
        raising(httpx.ConnectError),
        httpx.Response(503, text=f"body with {FAKE_KEY[:4]}"),
        httpx.Response(200, content=BODY),
    )

    fetch(client)

    first, second = [json.loads(line) for line in logs.getvalue().splitlines()]
    assert first["event"] == second["event"] == "eia request retry"
    assert (first["route"], first["attempt"], first["error_type"]) == (
        REGION_DATA,
        1,
        "ConnectError",
    )
    assert (second["attempt"], second["status_code"]) == (2, 503)
    assert FAKE_KEY not in logs.getvalue()
    assert "api.eia.gov" not in logs.getvalue()


@pytest.mark.parametrize("raised", [httpx.ConnectError, httpx.RemoteProtocolError])
def test_exhausted_connection_errors_leak_nothing(
    client: EiaClient, eia: Eia, logs: io.StringIO, raised: type[Exception]
) -> None:
    eia.answer(*[raising(raised)] * 5)

    error = failure_of(client)

    assert str(error) == f"EIA region-data: request failed ({raised.__name__})"
    assert len(eia.requests) == 5
    assert_no_secret(error, logs)
