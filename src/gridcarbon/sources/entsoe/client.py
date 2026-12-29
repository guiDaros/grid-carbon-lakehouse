"""ENTSO-E client: one request per (dataset, zone, chunk) over the shared core (specs/003, T3).

`D-n` refers to `specs/003-entsoe-ingestion/requirements.md`. `fetch_chunk` returns the body bytes
of one HTTP 200 response, exactly as received. What the body means (data, "no data" acknowledgement,
anything else) is decided later by `documents.classify`, after bronze is written (D-22).

Status handling comes from `SourceClient` (`gridcarbon.sources.transport`):
- 200: the body is returned. 429, 500, 502, 503, 504, 599, timeouts and connection errors are
  retried, 5 attempts in total, jittered backoff of 1 to 60 s, `Retry-After` honoured up to 60 s
  (NFR-2). 599 is retried for this source only (specs/006, D-40).
- 400 (also with reason code 999, which means wrong parameters, never "no data"), 401 (missing or
  invalid token), every other status and redirects: `EntsoeError`, no retry, never a body (D-26).
- The token is searched for, raw, URL-encoded and base64, in every response body whatever its
  status; a hit raises `TokenEchoError` and aborts the run (D-12).

ENTSO-E bans a client that exceeds its rate limit for about 10 minutes (`docs/sources.md`, ENTSO-E
finding 4). The client does not try to outlast a ban: the throttle keeps request starts, retries
included, at least 1 s apart, far below the documented 400 requests per minute (D-26), and the
shared retry policy gives up after 5 attempts. The run then fails and the next one recovers.

The token is a query parameter, so every URL holds it. It is added inside the transport's send
call only; URLs, parameters and bodies are never logged or put in an error. Errors carry the
dataset, the zone, the status code and exception class names.
"""

import time
from collections.abc import Callable
from typing import Final

import httpx
from pydantic import SecretStr

from gridcarbon.sources.entsoe.config import (
    BASE_URL,
    MIN_REQUEST_INTERVAL_SECONDS,
    TOKEN_PARAM,
    Dataset,
    Zone,
)
from gridcarbon.sources.entsoe.requests import request_params
from gridcarbon.sources.transport import RETRYABLE_STATUSES, SourceClient
from gridcarbon.windows import TimeWindow

# ENTSO-E has answered 599, a status outside the standard, to requests that succeed on a later
# try (specs/006, D-40). The other sources do not retry it.
_RETRYABLE_STATUSES: Final = RETRYABLE_STATUSES | {599}


class EntsoeError(Exception):
    """A request failed. Holds no URL, response body or exception message."""

    def __init__(
        self,
        reason: str,
        *,
        route: str,
        status_code: int | None = None,
        error_type: str | None = None,
    ) -> None:
        super().__init__(f"ENTSO-E {route}: {reason}")
        self.route = route
        self.status_code = status_code
        self.error_type = error_type


class TokenEchoError(EntsoeError):
    """A response holds the security token: the run must abort (D-12, AC-24)."""


def route_label(dataset: Dataset, zone: Zone) -> str:
    """`<dataset>/<zone>`: the label of errors and logs, and of the quarantine guard (design.md)."""
    return f"{dataset.name}/{zone.name}"


class EntsoeClient:
    """Sends ENTSO-E requests, at most one start per second, retries included (D-13, NFR-1).

    The throttle belongs to the instance and is not thread-safe: use one per process (D-8).
    """

    def __init__(
        self,
        http: httpx.Client,
        token: SecretStr,
        *,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        # Raises on a token too short to be searched for, before any request is sent.
        self._core = SourceClient(
            http,
            token,
            key_param=TOKEN_PARAM,
            min_interval=MIN_REQUEST_INTERVAL_SECONDS,
            error=EntsoeError,
            echo_error=TokenEchoError,
            logger_name=__name__,
            retry_event="entsoe request retry",
            retryable_statuses=_RETRYABLE_STATUSES,
            clock=clock,
            sleep=sleep,
        )

    def fetch_chunk(self, dataset: Dataset, zone: Zone, chunk: TimeWindow) -> bytes:
        """The body of the one HTTP 200 response for `dataset` and `zone` over `chunk`.

        Raises `TokenEchoError` if any response holds the token, whatever its status, and
        `EntsoeError` for a failure that is not retryable or that persists for `MAX_ATTEMPTS`.
        The body is not inspected here: a "no data" acknowledgement is also a 200 body.
        """
        return self._core.fetch(
            route_label(dataset, zone), BASE_URL, request_params(dataset, zone, chunk)
        )
