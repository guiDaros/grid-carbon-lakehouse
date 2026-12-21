"""Pure Open-Meteo request URL and parameters (specs/004, design.md "Requests").

Shared by the client and the fixture recorder. No key exists (D-12), but URLs are still never
logged (NFR-3).

A chunk is a window `[start, end)` of rows. The request covers the source times `start` to `end`
**inclusive**: `end_hour` is inclusive on both hosts (`docs/sources.md`, Open-Meteo recorder
run), and the last source time is the one D-9 needs for the radiation of the last row.
"""

from collections.abc import Sequence

from gridcarbon.coverage import Mode, require_aligned
from gridcarbon.sources.openmeteo.config import (
    FORECAST_URL,
    HISTORICAL_FORECAST_URL,
    HOUR_FORMAT,
    VARIABLE_NAMES,
    Zone,
)
from gridcarbon.windows import TimeWindow

Params = tuple[tuple[str, str], ...]


def data_url(mode: Mode) -> str:
    """D-3: a regular run uses the Forecast API, a backfill the Historical Forecast API."""
    return FORECAST_URL if mode is Mode.REGULAR else HISTORICAL_FORECAST_URL


def request_params(
    zone: Zone,
    chunk: TimeWindow,
    *,
    variables: Sequence[str] = VARIABLE_NAMES,
) -> Params:
    """The parameters of one request. `variables` is overridden only by the recorder's probes."""
    require_aligned(chunk)
    return (
        ("latitude", zone.latitude),
        ("longitude", zone.longitude),
        ("hourly", ",".join(variables)),
        ("wind_speed_unit", "ms"),
        ("timezone", "GMT"),
        ("start_hour", chunk.start.strftime(HOUR_FORMAT)),
        ("end_hour", chunk.end.strftime(HOUR_FORMAT)),
    )
