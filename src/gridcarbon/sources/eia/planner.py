"""Pure window planner and coverage-advance rule for EIA ingestion (specs/002, design.md).

No I/O, no clock, no storage: `now` and the coverage watermarks are passed in. `D-n` refers to
`specs/002-eia-ingestion/requirements.md`.

A window is `[start, end)` in physical UTC hours, each hour named by its start. EIA labels name
the end of the hour (D-28), so a chunk `[a, b)` is requested with the inclusive labels
`a + 1h` .. `b` (D-5).
"""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Final

from gridcarbon.coverage import (
    HOUR,
    FutureEndError,
    GapTooLargeError,
    MissingCoverageError,
    Mode,
    Stream,
    floor_hour,
    require_aligned,
    require_hour,
    split,
)
from gridcarbon.sources.eia.config import (
    CHUNK_SIZE,
    FORECAST_HORIZON,
    FUEL_TYPE_DATA,
    INTERCHANGE_DATA,
    LABEL_FORMAT,
    MAX_GAP,
    REGION_DATA,
    REPROCESSING_WINDOW,
    RESPONDENTS,
    ROUTES,
)
from gridcarbon.windows import TimeWindow

REGION_REALISED: Final = Stream(REGION_DATA, forecast=False)
REGION_FORECAST: Final = Stream(REGION_DATA, forecast=True)
FUEL_TYPE: Final = Stream(FUEL_TYPE_DATA, forecast=False)
INTERCHANGE: Final = Stream(INTERCHANGE_DATA, forecast=False)
# Run order (design.md "Flow").
STREAMS: Final[tuple[Stream, ...]] = (REGION_REALISED, REGION_FORECAST, FUEL_TYPE, INTERCHANGE)


@dataclass(frozen=True)
class StreamPlan:
    """The window of one stream and its chunks, oldest first."""

    stream: Stream
    window: TimeWindow
    chunks: tuple[TimeWindow, ...]


@dataclass(frozen=True)
class Plan:
    """A planned run. `requested` is `None` in a regular run."""

    mode: Mode
    requested: TimeWindow | None
    effective: TimeWindow
    streams: tuple[StreamPlan, ...]


def plan(
    requested: TimeWindow | None,
    now: datetime,
    coverage: Mapping[tuple[str, str], datetime],
) -> Plan:
    """Plan a run: backfill if `requested` is given, otherwise a regular run.

    `coverage` maps (route, respondent) to `covered_through`, the start of the last hour
    covered (D-38); for `interchange-data` the respondent is the `fromba` value. Pairs that are
    not configured are ignored. A backfill does not read `coverage`.
    """
    current_hour = floor_hour(now)
    if requested is None:
        effective = _regular_window(current_hour, coverage)
        forecast_end = effective.end + FORECAST_HORIZON
        mode = Mode.REGULAR
    else:
        effective = _backfill_window(requested, current_hour)
        forecast_end = effective.end
        mode = Mode.BACKFILL

    streams = tuple(
        _stream_plan(
            stream, TimeWindow(effective.start, forecast_end if stream.forecast else effective.end)
        )
        for stream in STREAMS
    )
    return Plan(mode=mode, requested=requested, effective=effective, streams=streams)


def chunk(window: TimeWindow) -> tuple[TimeWindow, ...]:
    """Split `window` into contiguous slices of at most `CHUNK_SIZE`, oldest first (D-31)."""
    return split(window, CHUNK_SIZE)


def request_labels(window: TimeWindow) -> tuple[str, str]:
    """EIA `start` and `end` labels, both inclusive, for `window` (D-5, D-28)."""
    require_aligned(window)
    return (window.start + HOUR).strftime(LABEL_FORMAT), window.end.strftime(LABEL_FORMAT)


def _regular_window(end: datetime, coverage: Mapping[tuple[str, str], datetime]) -> TimeWindow:
    """D-29, D-37, D-38: start from the least-covered pair, re-pulling at least 72 hours."""
    pairs = [(route, respondent) for route in ROUTES for respondent in RESPONDENTS]
    missing = [pair for pair in pairs if pair not in coverage]
    if missing:
        names = ", ".join(f"{route}/{respondent}" for route, respondent in missing)
        raise MissingCoverageError(
            f"no coverage watermark for {names}; run a backfill with --start and --end first"
        )
    base = min(require_hour("covered_through", coverage[pair]) for pair in pairs)
    gap = end - (base + HOUR)
    if gap > MAX_GAP:
        raise GapTooLargeError(
            f"coverage ends at {base.isoformat()}, {gap} before {end.isoformat()}, more than "
            f"{MAX_GAP}; run a backfill with --start {(base + HOUR).isoformat()}"
        )
    return TimeWindow(min(base + HOUR, end - REPROCESSING_WINDOW), end)


def _backfill_window(requested: TimeWindow, current_hour: datetime) -> TimeWindow:
    """D-17, D-23, D-39: an aligned window ending no later than the current hour, padded."""
    require_aligned(requested)
    if requested.end > current_hour:
        raise FutureEndError(
            f"--end {requested.end.isoformat()} is later than the current hour; "
            f"the latest accepted --end is {current_hour.isoformat()}"
        )
    return TimeWindow(requested.start - REPROCESSING_WINDOW, requested.end)


def _stream_plan(stream: Stream, window: TimeWindow) -> StreamPlan:
    return StreamPlan(stream=stream, window=window, chunks=chunk(window))
