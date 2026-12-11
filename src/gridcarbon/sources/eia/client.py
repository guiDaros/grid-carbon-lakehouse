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
from pydantic import SecretStr

from gridcarbon.coverage import Stream
from gridcarbon.sources.eia.config import MAX_PAGES, MIN_REQUEST_INTERVAL_SECONDS, PAGE_LENGTH
from gridcarbon.sources.eia.models import EnvelopeError, parse_envelope
from gridcarbon.sources.eia.requests import Params, data_url, request_params
from gridcarbon.sources.transport import SourceClient
from gridcarbon.windows import TimeWindow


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
        self._core = SourceClient(
            http,
            key,
            key_param="api_key",
            min_interval=MIN_REQUEST_INTERVAL_SECONDS,
            error=EiaError,
            echo_error=KeyEchoError,
            logger_name=__name__,
            retry_event="eia request retry",
            clock=clock,
            sleep=sleep,
        )

    def fetch(self, route: str, params: Params) -> bytes:
        """The body of one HTTP 200 response. `params` must not hold the key.

        Raises `KeyEchoError` if any response holds the key, whatever its status, and
        `EiaError` for a failure that is not retryable or that persists for `MAX_ATTEMPTS`.
        """
        return self._core.fetch(route, data_url(route), params)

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
