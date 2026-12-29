"""Shared single-request HTTP core: throttle, retry, status and echo checks (specs/002, 003 D-14).

Moved from `gridcarbon.sources.eia.client`. `D-n` refers to
`specs/002-eia-ingestion/requirements.md`. `SourceClient.fetch` returns the body bytes of one
HTTP 200 response, throttled, retried and checked for the key. Pagination and the request
parameters stay with each source.

The key is a query parameter, so every request URL holds it and httpx exceptions can quote that
URL. It is added to the parameters only inside the send call; URLs are never logged; errors are
built from fixed text, the label, the status code and exception class names, and are raised
outside any `except` block, so no httpx exception is attached to them.

A source without a key (specs/004, D-12) passes `None` for the key, its parameter name and the
echo error: nothing is added to the parameters and there is no echo check. URLs stay unlogged.
"""

import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Final, Protocol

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

# D-6: attempts in total; exponential backoff with jitter; numeric `Retry-After` cap.
MAX_ATTEMPTS: Final = 5
BACKOFF_MIN_SECONDS: Final = 1.0
BACKOFF_MAX_SECONDS: Final = 60.0
RETRY_AFTER_CAP_SECONDS: Final = 60.0

# Design choice; same value as `gridcarbon.sources.credentials.TIMEOUT_SECONDS`.
REQUEST_TIMEOUT_SECONDS: Final = 30.0

# D-6, D-45: these statuses, timeouts and connection errors are retried; nothing else.
RETRYABLE_STATUSES = frozenset({429, 500, 502, 503, 504})
# `NetworkError` is httpx's family of connect, read, write and close failures;
# `RemoteProtocolError` is how it reports a server that disconnects without a response.
RETRYABLE_ERRORS = (httpx.TimeoutException, httpx.NetworkError, httpx.RemoteProtocolError)

# The multiplier is `BACKOFF_MIN_SECONDS`: waits of about 1, 2, 4 and 8 s, plus up to 1 s.
_backoff = wait_exponential_jitter(
    multiplier=BACKOFF_MIN_SECONDS, min=BACKOFF_MIN_SECONDS, max=BACKOFF_MAX_SECONDS
)

# Query parameters in send order; the key is never part of them.
Params = Sequence[tuple[str, str]]


class ErrorFactory(Protocol):
    """A source's exception class: built from fixed text, never from a URL or a body."""

    def __call__(
        self,
        reason: str,
        *,
        route: str,
        status_code: int | None = None,
        error_type: str | None = None,
    ) -> Exception: ...


@dataclass(frozen=True)
class _Attempt:
    """Outcome of one attempt; `failure` is None only for a HTTP 200 response."""

    body: bytes = b""
    failure: str | None = None
    retryable: bool = False
    status_code: int | None = None
    error_type: str | None = None
    retry_after: float | None = None


class SourceClient:
    """Sends one request at a time, at most one start per `min_interval`, retries included.

    The throttle belongs to the instance and is not thread-safe: use one per process.
    `key_param` names the query parameter that carries the key; `error` and `echo_error` are
    the source's exception classes; `logger_name` and `retry_event` name the retry log line.
    `key`, `key_param` and `echo_error` are given together, or are all `None`.
    `retryable_statuses` lets one source retry a status the others do not (specs/003, NFR-2).
    """

    def __init__(
        self,
        http: httpx.Client,
        key: SecretStr | None,
        *,
        key_param: str | None,
        min_interval: float,
        error: ErrorFactory,
        echo_error: ErrorFactory | None,
        logger_name: str,
        retry_event: str,
        retryable_statuses: frozenset[int] = RETRYABLE_STATUSES,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if (key is None) != (key_param is None) or (key is None) != (echo_error is None):
            raise ValueError("key, key_param and echo_error are given together, or not at all")
        # Raises on a key too short to be searched for, before any request is sent.
        if key is not None:
            contains_secret(b"", key)
        self._http = http
        self._key = key
        self._key_param = key_param
        self._min_interval = min_interval
        self._error = error
        self._echo_error = echo_error
        self._logger_name = logger_name
        self._retry_event = retry_event
        self._retryable_statuses = retryable_statuses
        self._clock = clock
        self._sleep = sleep
        self._last_start: float | None = None

    def fetch(self, label: str, url: str, params: Params) -> bytes:
        """The body of one HTTP 200 response. `params` must not hold the key.

        With a key, raises the `echo_error` class if any response holds it, whatever its status.
        Raises the `error` class for a failure that is not retryable or that persists for
        `MAX_ATTEMPTS`.
        """
        retrying = Retrying(
            retry=retry_if_result(_is_retryable),
            stop=stop_after_attempt(MAX_ATTEMPTS),
            wait=_wait_seconds,
            sleep=self._sleep,
            before_sleep=lambda state: self._log_retry(label, state),
            # After the last attempt, hand back its outcome instead of raising `RetryError`.
            retry_error_callback=_last_attempt,
        )
        attempt = retrying(self._attempt, label, url, params)
        if attempt.failure is not None:
            raise self._error(
                attempt.failure,
                route=label,
                status_code=attempt.status_code,
                error_type=attempt.error_type,
            )
        return attempt.body

    def _attempt(self, label: str, url: str, params: Params) -> _Attempt:
        self._throttle()
        response = self._send(url, params)
        if isinstance(response, _Attempt):
            return response
        # Before anything else, whatever the status (D-12).
        if (
            self._key is not None
            and self._echo_error is not None
            and contains_secret(response.content, self._key)
        ):
            raise self._echo_error(
                f"the response holds the API key (HTTP {response.status_code})",
                route=label,
                status_code=response.status_code,
            )
        failure = status_failure(response.status_code)
        if failure is None:
            return _Attempt(body=response.content)
        return _Attempt(
            failure=failure,
            retryable=response.status_code in self._retryable_statuses,
            status_code=response.status_code,
            retry_after=_retry_after_seconds(response.headers.get("Retry-After")),
        )

    def _send(self, url: str, params: Params) -> httpx.Response | _Attempt:
        """One GET, with the key added here only. A failure to get a response is an outcome."""
        try:
            auth = (
                ()
                if self._key is None or self._key_param is None
                else ((self._key_param, self._key.get_secret_value()),)
            )
            return self._http.get(
                url,
                params=(*params, *auth),
                timeout=REQUEST_TIMEOUT_SECONDS,
                follow_redirects=False,
            )
        except Exception as error:
            # Broad on purpose: any message here could quote the URL with the key.
            name = type(error).__name__
            return _Attempt(
                failure=f"request failed ({name})",
                retryable=isinstance(error, RETRYABLE_ERRORS),
                error_type=name,
            )

    def _throttle(self) -> None:
        """Wait until `min_interval` after the previous request start."""
        if self._last_start is not None:
            remaining = self._last_start + self._min_interval - self._clock()
            if remaining > 0:
                self._sleep(remaining)
        self._last_start = self._clock()

    def _log_retry(self, label: str, state: RetryCallState) -> None:
        """Fields only from our own values: no URL, parameters, headers or body (NFR-4)."""
        attempt = _last_attempt(state)
        structlog.stdlib.get_logger(self._logger_name).warning(
            self._retry_event,
            route=label,
            attempt=state.attempt_number,
            status_code=attempt.status_code,
            error_type=attempt.error_type,
            wait_seconds=round(state.upcoming_sleep, 3),
        )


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
