"""Send one message to a Discord webhook (specs/006, FR-9).

The webhook URL holds a token, so the whole URL is a secret. It is read only inside the send
call. Errors are built from fixed text, the status code and exception class names, and are
raised outside any `except` block, so that no httpx exception, which can quote the URL, is
attached to them. Every response body is searched for the URL and its token. Redirects are
not followed.

Retries follow the source transport's policy (`gridcarbon.sources.transport`): the same
statuses and connection errors, the same backoff and attempts, `Retry-After` capped. A POST
whose response is lost is sent again, so a message can arrive twice.
"""

import re
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Final
from urllib.parse import urlsplit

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

from gridcarbon.echo import MIN_SECRET_LENGTH, contains_secret
from gridcarbon.sources.transport import (
    BACKOFF_MAX_SECONDS,
    BACKOFF_MIN_SECONDS,
    MAX_ATTEMPTS,
    REQUEST_TIMEOUT_SECONDS,
    RETRY_AFTER_CAP_SECONDS,
    RETRYABLE_ERRORS,
    RETRYABLE_STATUSES,
)

# Discord may send fractional seconds, which the source transport ignores.
_RETRY_AFTER: Final = re.compile(r"[0-9]{1,9}(\.[0-9]{1,9})?")

_backoff = wait_exponential_jitter(
    multiplier=BACKOFF_MIN_SECONDS, min=BACKOFF_MIN_SECONDS, max=BACKOFF_MAX_SECONDS
)
_log = structlog.get_logger(__name__)


class WebhookError(RuntimeError):
    """A message was not delivered. The message is safe to log and to store."""


@dataclass(frozen=True)
class _Attempt:
    """Outcome of one attempt; `failure` is None only for a 2xx response."""

    failure: str | None = None
    retryable: bool = False
    retry_after: float | None = None


class Webhook:
    """One webhook. Raises `WebhookError` on a URL that is not a usable https webhook."""

    def __init__(
        self, url: SecretStr, http: httpx.Client, *, sleep: Callable[[float], None] | None = None
    ) -> None:
        self._url = url
        self._token = _token(url)
        self._http = http
        self._sleep = sleep or time.sleep

    def send(self, text: str) -> None:
        """Post `text`, mentioning nobody. Raises `WebhookError` if it is not accepted."""
        retrying = Retrying(
            retry=retry_if_result(_is_retryable),
            stop=stop_after_attempt(MAX_ATTEMPTS),
            wait=_wait_seconds,
            sleep=self._sleep,
            before_sleep=_log_retry,
            retry_error_callback=_last_attempt,
        )
        attempt = retrying(self._post, text)
        if attempt.failure is not None:
            raise WebhookError(attempt.failure)

    def _post(self, text: str) -> _Attempt:
        try:
            response = self._http.post(
                self._url.get_secret_value(),
                json={"content": text, "allowed_mentions": {"parse": []}},
                timeout=REQUEST_TIMEOUT_SECONDS,
                follow_redirects=False,
            )
        except Exception as error:  # broad on purpose: the message could quote the URL
            return _Attempt(
                failure=f"request failed ({type(error).__name__})",
                retryable=isinstance(error, RETRYABLE_ERRORS),
            )
        status = response.status_code
        if contains_secret(response.content, self._url) or contains_secret(
            response.content, self._token
        ):
            return _Attempt(failure=f"the response holds the webhook URL (HTTP {status})")
        if response.is_success:
            return _Attempt()
        return _Attempt(
            failure=f"HTTP {status}",
            retryable=status in RETRYABLE_STATUSES,
            retry_after=_retry_after_seconds(response.headers.get("Retry-After")),
        )


def _token(url: SecretStr) -> SecretStr:
    """The last path segment of an https URL."""
    value = url.get_secret_value()
    token = ""
    try:
        parts = urlsplit(value)
        if parts.scheme == "https" and parts.netloc:
            token = parts.path.rstrip("/").rsplit("/", 1)[-1]
    except ValueError:  # its message quotes the URL
        token = ""
    if len(token) < MIN_SECRET_LENGTH or any(c.isspace() or not c.isprintable() for c in value):
        raise WebhookError("the webhook URL is not an https webhook URL")
    return SecretStr(token)


def _retry_after_seconds(header: str | None) -> float | None:
    if header is None or not _RETRY_AFTER.fullmatch(header):
        return None
    return min(float(header), RETRY_AFTER_CAP_SECONDS)


def _last_attempt(state: RetryCallState) -> _Attempt:
    if state.outcome is None:  # tenacity sets it before any retry decision
        raise RuntimeError("retry state has no outcome")
    attempt: _Attempt = state.outcome.result()
    return attempt


def _is_retryable(attempt: _Attempt) -> bool:
    return attempt.retryable


def _wait_seconds(state: RetryCallState) -> float:
    retry_after = _last_attempt(state).retry_after
    return _backoff(state) if retry_after is None else retry_after


def _log_retry(state: RetryCallState) -> None:
    _log.warning(
        "webhook retry",
        attempt=state.attempt_number,
        failure=_last_attempt(state).failure,
        wait_seconds=round(state.upcoming_sleep, 3),
    )
