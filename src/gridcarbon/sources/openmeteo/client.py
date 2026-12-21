"""Open-Meteo client: one request per (zone, chunk) over the shared core (specs/004, T3).

`D-n`, `NFR-n` refer to `specs/004-openmeteo-ingestion/requirements.md`. `fetch_chunk` returns the
body bytes of one HTTP 200 response, exactly as received; what the body means is decided later by
the parser, after bronze is written.

Throttle, retry and status handling come from `SourceClient` (`gridcarbon.sources.transport`),
without a key (D-12): at most one request start per second, retries included; 429, 500, 502, 503,
504, timeouts and connection errors are retried (NFR-2); anything else, HTTP 400 and redirects
included, is an `OpenMeteoError`.

URLs, parameters and bodies (the API's `reason` included) are never logged or put in an error
(NFR-3). Errors carry the dataset, the zone, the status code and exception class names.
"""

import time
from collections.abc import Callable

import httpx

from gridcarbon.coverage import Mode
from gridcarbon.sources.openmeteo.config import (
    MIN_REQUEST_INTERVAL_SECONDS,
    WEATHER_HOURLY,
    Zone,
)
from gridcarbon.sources.openmeteo.requests import data_url, request_params
from gridcarbon.sources.transport import SourceClient
from gridcarbon.windows import TimeWindow


class OpenMeteoError(Exception):
    """A request failed. Holds no URL, response body or exception message."""

    def __init__(
        self,
        reason: str,
        *,
        route: str,
        status_code: int | None = None,
        error_type: str | None = None,
    ) -> None:
        super().__init__(f"Open-Meteo {route}: {reason}")
        self.route = route
        self.status_code = status_code
        self.error_type = error_type


def route_label(zone: Zone) -> str:
    """`weather_hourly/<zone>`: the label of errors, logs and the quarantine guard."""
    return f"{WEATHER_HOURLY}/{zone.name}"


class OpenMeteoClient:
    """Sends Open-Meteo requests, at most one start per second (NFR-1).

    The throttle belongs to the instance and is not thread-safe: use one per process (D-16).
    """

    def __init__(
        self,
        http: httpx.Client,
        *,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._core = SourceClient(
            http,
            None,
            key_param=None,
            min_interval=MIN_REQUEST_INTERVAL_SECONDS,
            error=OpenMeteoError,
            echo_error=None,
            logger_name=__name__,
            retry_event="openmeteo request retry",
            clock=clock,
            sleep=sleep,
        )

    def fetch_chunk(self, mode: Mode, zone: Zone, chunk: TimeWindow) -> bytes:
        """The body of the one HTTP 200 response for `zone` over `chunk`, or `OpenMeteoError`."""
        return self._core.fetch(route_label(zone), data_url(mode), request_params(zone, chunk))
