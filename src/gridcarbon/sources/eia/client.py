"""EIA HTTP client: throttle, retry, status and echo checks, and pagination (specs/002, T5a, T5b).

`D-n` refers to `specs/002-eia-ingestion/requirements.md`. `fetch` returns the body bytes of one
HTTP 200 response; `fetch_chunk` reads every page of a (stream, chunk) through it, so each page
is throttled, retried and checked for the key.

The key is a query parameter, so every request URL holds it and httpx exceptions can quote that
URL. It is added to the parameters only inside the send call; URLs are never logged; errors are
built from fixed text, the route, the status code and exception class names, and are raised
outside any `except` block, so no httpx exception is attached to them.
"""

import time
from collections.abc import Callable
from dataclasses import dataclass
from math import ceil

import httpx
import structlog
from pydantic import SecretStr
from tenacity import (
    RetryCallState,
    Retrying,
    retry_if_result,
    stop_after_attempt,
    wait_exponential_jitter,
)

from gridcarbon.echo import contains_secret
from gridcarbon.sources.credentials import status_failure
from gridcarbon.sources.eia.config import (
    BACKOFF_MAX_SECONDS,
    BACKOFF_MIN_SECONDS,
    MAX_ATTEMPTS,
    MAX_PAGES,
    MIN_REQUEST_INTERVAL_SECONDS,
    PAGE_LENGTH,
    REQUEST_TIMEOUT_SECONDS,
    RETRY_AFTER_CAP_SECONDS,
)
from gridcarbon.sources.eia.models import EnvelopeError, parse_envelope
from gridcarbon.sources.eia.planner import Stream
from gridcarbon.sources.eia.requests import Params, data_url, request_params
from gridcarbon.windows import TimeWindow

# D-6, D-45: these statuses, timeouts and connection errors are retried; nothing else.
RETRYABLE_STATUSES = frozenset({429, 500, 502, 503, 504})
# `NetworkError` is httpx's family of connect, read, write and close failures;
# `RemoteProtocolError` is how it reports a server that disconnects without a response.
_RETRYABLE_ERRORS = (httpx.TimeoutException, httpx.NetworkError, httpx.RemoteProtocolError)

# The multiplier is `BACKOFF_MIN_SECONDS`: waits of about 1, 2, 4 and 8 s, plus up to 1 s.
_backoff = wait_exponential_jitter(
    multiplier=BACKOFF_MIN_SECONDS, min=BACKOFF_MIN_SECONDS, max=BACKOFF_MAX_SECONDS
)


class EiaError(Exception):
    """A request failed. Holds no URL, response body or exception message."""

    def __init__(
        self,
        reason: str,
        *,
        route: str,
        status_code: int | None = None,
        error_type: str | None = None,
    ) -> None:
        super().__init__(f"EIA {route}: {reason}")
        self.route = route
        self.status_code = status_code
        self.error_type = error_type


class KeyEchoError(EiaError):
    """A response holds the API key: the run must abort (D-27, AC-17)."""


@dataclass(frozen=True)
class Page:
    """One HTTP 200 body, exactly as received, and the `offset` it was requested with."""

    offset: int
    body: bytes


@dataclass(frozen=True)
class Chunk:
    """All pages of a (stream, chunk), complete: their rows add up to `total` (D-31)."""

    total: int
    pages: tuple[Page, ...]


@dataclass(frozen=True)
class _Attempt:
    """Outcome of one attempt; `failure` is None only for a HTTP 200 response."""

    body: bytes = b""
    failure: str | None = None
    retryable: bool = False
    status_code: int | None = None
    error_type: str | None = None
    retry_after: float | None = None


class EiaClient:
    """Sends EIA requests, at most one start per second, retries included (D-7, D-25).

    The throttle belongs to the instance and is not thread-safe: use one per process.
    """

    def __init__(
        self,
        http: httpx.Client,
        key: SecretStr,
        *,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        # Raises on a key too short to be searched for, before any request is sent.
        contains_secret(b"", key)
        self._http = http
        self._key = key
        self._clock = clock
        self._sleep = sleep
        self._last_start: float | None = None

    def fetch(self, route: str, params: Params) -> bytes:
        """The body of one HTTP 200 response. `params` must not hold the key.

        Raises `KeyEchoError` if any response holds the key, whatever its status, and
        `EiaError` for a failure that is not retryable or that persists for `MAX_ATTEMPTS`.
        """
        retrying = Retrying(
            retry=retry_if_result(_is_retryable),
            stop=stop_after_attempt(MAX_ATTEMPTS),
            wait=_wait_seconds,
            sleep=self._sleep,
            before_sleep=lambda state: _log_retry(route, state),
            # After the last attempt, hand back its outcome instead of raising `RetryError`.
            retry_error_callback=_last_attempt,
        )
        attempt = retrying(self._attempt, route, params)
        if attempt.failure is not None:
            raise EiaError(
                attempt.failure,
                route=route,
                status_code=attempt.status_code,
                error_type=attempt.error_type,
            )
        return attempt.body

    def fetch_chunk(
        self, stream: Stream, window: TimeWindow, *, length: int = PAGE_LENGTH
    ) -> Chunk:
        """Every page of `stream` over the chunk `window`, or an `EiaError` (D-9, D-31, FR-4).

        `offset` advances by the rows received. The chunk is complete only if the rows of all
        pages add up to `total`, which must be the same on every page. EIA's top-level
        "incomplete return" warning is on every paged response, the last page included, so it
        is not looked at. Nothing is returned for a chunk that fails.
        """
        route = stream.route
        pages: list[Page] = []
        collected = 0
        total: int | None = None
        while total is None or collected < total:
            if len(pages) >= MAX_PAGES:
                raise EiaError("too many pages for one chunk", route=route)
            body = self.fetch(
                route, request_params(stream, window, offset=collected, length=length)
            )
            try:
                envelope = parse_envelope(body).response
            except EnvelopeError as error:
                raise EiaError(
                    "invalid response envelope", route=route, error_type=error.error_type
                ) from None
            if total is None:
                total = envelope.total
                if ceil(total / length) > MAX_PAGES:
                    raise EiaError("total needs too many pages for one chunk", route=route)
            elif envelope.total != total:
                raise EiaError("total changed between pages", route=route)
            rows = len(envelope.data)
            if rows == 0 and collected < total:
                raise EiaError("a page is empty before total is reached", route=route)
            if collected + rows > total:
                raise EiaError("more rows than total", route=route)
            pages.append(Page(offset=collected, body=body))
            collected += rows
        return Chunk(total=total, pages=tuple(pages))

    def _attempt(self, route: str, params: Params) -> _Attempt:
        self._throttle()
        response = self._send(route, params)
        if isinstance(response, _Attempt):
            return response
        # Before anything else, whatever the status (D-12).
        if contains_secret(response.content, self._key):
            raise KeyEchoError(
                f"the response holds the API key (HTTP {response.status_code})",
                route=route,
                status_code=response.status_code,
            )
        failure = status_failure(response.status_code)
        if failure is None:
            return _Attempt(body=response.content)
        return _Attempt(
            failure=failure,
            retryable=response.status_code in RETRYABLE_STATUSES,
            status_code=response.status_code,
            retry_after=_retry_after_seconds(response.headers.get("Retry-After")),
        )

    def _send(self, route: str, params: Params) -> httpx.Response | _Attempt:
        """One GET, with the key added here only. A failure to get a response is an outcome."""
        try:
            return self._http.get(
                data_url(route),
                params=(*params, ("api_key", self._key.get_secret_value())),
                timeout=REQUEST_TIMEOUT_SECONDS,
                follow_redirects=False,
            )
        except Exception as error:
            # Broad on purpose: any message here could quote the URL with the key.
            name = type(error).__name__
            return _Attempt(
                failure=f"request failed ({name})",
                retryable=isinstance(error, _RETRYABLE_ERRORS),
                error_type=name,
            )

    def _throttle(self) -> None:
        """Wait until `MIN_REQUEST_INTERVAL_SECONDS` after the previous request start."""
        if self._last_start is not None:
            remaining = self._last_start + MIN_REQUEST_INTERVAL_SECONDS - self._clock()
            if remaining > 0:
                self._sleep(remaining)
        self._last_start = self._clock()


def _retry_after_seconds(header: str | None) -> float | None:
    """A `Retry-After` in whole seconds, capped; any other form is ignored (D-6)."""
    if header is None or not (header.isascii() and header.isdecimal()):
        return None
    return min(float(header), RETRY_AFTER_CAP_SECONDS)


def _last_attempt(state: RetryCallState) -> _Attempt:
    if state.outcome is None:  # tenacity sets it before any retry decision
        raise RuntimeError("retry state has no outcome")
    # `Any` in tenacity's types: the outcome is whatever `_attempt` returned.
    attempt: _Attempt = state.outcome.result()
    return attempt


def _is_retryable(attempt: _Attempt) -> bool:
    return attempt.retryable


def _wait_seconds(state: RetryCallState) -> float:
    retry_after = _last_attempt(state).retry_after
    return _backoff(state) if retry_after is None else retry_after


def _log_retry(route: str, state: RetryCallState) -> None:
    """Fields only from our own values: no URL, parameters, headers or body (NFR-4)."""
    attempt = _last_attempt(state)
    structlog.stdlib.get_logger(__name__).warning(
        "eia request retry",
        route=route,
        attempt=state.attempt_number,
        status_code=attempt.status_code,
        error_type=attempt.error_type,
        wait_seconds=round(state.upcoming_sleep, 3),
    )
