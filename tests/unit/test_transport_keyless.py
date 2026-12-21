"""`SourceClient` without a key (specs/004, D-12, NFR-1, NFR-2, AC-21)."""

import itertools
from collections.abc import Iterator

import httpx
import pytest
import respx
from pydantic import SecretStr

from gridcarbon.sources.transport import MAX_ATTEMPTS, ErrorFactory, SourceClient

URL = "https://api.example.test/v1/forecast"
PARAMS = (("latitude", "1.0"), ("hourly", "temperature_2m"))
MIN_INTERVAL = 2.5


class KeylessError(Exception):
    def __init__(
        self,
        reason: str,
        *,
        route: str,
        status_code: int | None = None,
        error_type: str | None = None,
    ) -> None:
        super().__init__(f"{route}: {reason}")
        self.status_code = status_code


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
def client(time: FakeTime) -> Iterator[SourceClient]:
    with httpx.Client() as http:
        yield SourceClient(
            http,
            None,
            key_param=None,
            min_interval=MIN_INTERVAL,
            error=KeylessError,
            echo_error=None,
            logger_name="gridcarbon.keyless",
            retry_event="keyless request retry",
            clock=time.clock,
            sleep=time.sleep,
        )


@pytest.fixture
def router() -> Iterator[respx.MockRouter]:
    with respx.mock(assert_all_mocked=True, assert_all_called=False) as mock:
        yield mock


def test_only_the_given_parameters_are_sent(client: SourceClient, router: respx.MockRouter) -> None:
    route = router.get(URL).mock(return_value=httpx.Response(200, content=b"{}"))

    assert client.fetch("weather/FR", URL, PARAMS) == b"{}"

    assert tuple(route.calls.last.request.url.params.multi_items()) == PARAMS


def test_requests_and_retries_are_spaced_by_the_interval(
    client: SourceClient, router: respx.MockRouter, time: FakeTime
) -> None:
    starts: list[float] = []
    answers = iter([429, 200, 200])

    def answer(request: httpx.Request) -> httpx.Response:
        starts.append(time.now)
        return httpx.Response(next(answers), content=b"x")

    router.get(URL).mock(side_effect=answer)

    client.fetch("weather/FR", URL, PARAMS)  # one retry
    client.fetch("weather/FR", URL, PARAMS)

    assert len(starts) == 3
    assert all(later - earlier >= MIN_INTERVAL for earlier, later in itertools.pairwise(starts))


def test_a_persistent_retryable_status_fails_after_all_attempts(
    client: SourceClient, router: respx.MockRouter
) -> None:
    route = router.get(URL).mock(return_value=httpx.Response(503))

    with pytest.raises(KeylessError) as caught:
        client.fetch("weather/FR", URL, PARAMS)

    assert route.call_count == MAX_ATTEMPTS
    assert caught.value.status_code == 503


def test_a_400_is_not_retried_and_its_text_is_not_in_the_error(
    client: SourceClient, router: respx.MockRouter
) -> None:
    route = router.get(URL).mock(return_value=httpx.Response(400, json={"reason": "bad thing"}))

    with pytest.raises(KeylessError) as caught:
        client.fetch("weather/FR", URL, PARAMS)

    assert route.call_count == 1
    assert "bad thing" not in str(caught.value)
    assert "example.test" not in str(caught.value)


@pytest.mark.parametrize(
    ("key", "key_param", "echo_error"),
    [
        (SecretStr("0123456789"), None, None),
        (None, "api_key", None),
        (None, None, KeylessError),
        (SecretStr("0123456789"), "api_key", None),
    ],
)
def test_the_key_its_name_and_the_echo_error_go_together(
    key: SecretStr | None, key_param: str | None, echo_error: ErrorFactory | None
) -> None:
    with httpx.Client() as http, pytest.raises(ValueError, match="together"):
        SourceClient(
            http,
            key,
            key_param=key_param,
            min_interval=MIN_INTERVAL,
            error=KeylessError,
            echo_error=echo_error,
            logger_name="gridcarbon.keyless",
            retry_event="keyless request retry",
        )
