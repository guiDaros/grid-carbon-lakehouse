"""Pure window planner for ENTSO-E ingestion (specs/003, design.md "Planner").

No I/O, no clock, no storage: `now` and the coverage watermarks are passed in. `D-n` refers to
`specs/003-entsoe-ingestion/requirements.md`.

A window is `[start, end)` in physical UTC hours, each hour named by its start. The window rules
and errors are shared with EIA (`gridcarbon.coverage`).
"""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime

from gridcarbon.coverage import (
    HOUR,
    FutureEndError,
    GapTooLargeError,
    MissingCoverageError,
    Mode,
    floor_hour,
    require_aligned,
    require_hour,
    split,
)
from gridcarbon.sources.entsoe.config import (
    CHUNK_SIZE,
    DATASETS,
    DAY_AHEAD_HORIZON,
    DAY_AHEAD_PRICE,
    MAX_GAP,
    REPROCESSING_WINDOW,
    ZONES,
    Dataset,
    Zone,
)
from gridcarbon.windows import TimeWindow


@dataclass(frozen=True)
class PairPlan:
    """The window of one (dataset, zone) pair and its chunks, oldest first."""

    dataset: Dataset
    zone: Zone
    window: TimeWindow
    chunks: tuple[TimeWindow, ...]


@dataclass(frozen=True)
class Plan:
    """A planned run. `requested` is `None` in a regular run; `pairs` follow the run order."""

    mode: Mode
    requested: TimeWindow | None
    effective: TimeWindow
    pairs: tuple[PairPlan, ...]


def plan(
    requested: TimeWindow | None,
    now: datetime,
    coverage: Mapping[tuple[str, str], datetime],
) -> Plan:
    """Plan a run: backfill if `requested` is given, otherwise a regular run.

    `coverage` maps (dataset name, zone name) to `covered_through`, the start of the last hour
    covered. Pairs that are not configured are ignored. A backfill does not read `coverage`.
    Only a regular run requests `A44` beyond `end` (D-16, FR-17).
    """
    current_hour = floor_hour(now)
    if requested is None:
        effective = _regular_window(current_hour, coverage)
        day_ahead_end = effective.end + DAY_AHEAD_HORIZON
        mode = Mode.REGULAR
    else:
        effective = _backfill_window(requested, current_hour)
        day_ahead_end = effective.end
        mode = Mode.BACKFILL

    pairs = tuple(
        _pair_plan(
            dataset,
            zone,
            TimeWindow(
                effective.start, day_ahead_end if dataset.name == DAY_AHEAD_PRICE else effective.end
            ),
        )
        for dataset in DATASETS
        for zone in ZONES
    )
    return Plan(mode=mode, requested=requested, effective=effective, pairs=pairs)


def chunk(window: TimeWindow) -> tuple[TimeWindow, ...]:
    """Split `window` into contiguous slices of at most `CHUNK_SIZE`, oldest first."""
    return split(window, CHUNK_SIZE)


def coverage_chunk(window: TimeWindow, end: datetime) -> TimeWindow | None:
    """The part of chunk `window` before the run's `end`, for the watermark call; else `None`.

    `covered_through` is then never later than `end - 1h` (FR-14, D-16). A chunk starting at or
    after `end` (`A44` beyond the window) makes no call.
    """
    require_aligned(window)
    require_hour("end", end)
    if window.start >= end:
        return None
    return TimeWindow(window.start, min(window.end, end))


def _regular_window(end: datetime, coverage: Mapping[tuple[str, str], datetime]) -> TimeWindow:
    """FR-4, D-7: start from the least-covered pair, re-pulling at least 72 hours."""
    pairs = [(dataset.name, zone.name) for dataset in DATASETS for zone in ZONES]
    missing = [pair for pair in pairs if pair not in coverage]
    if missing:
        names = ", ".join(f"{dataset}/{zone}" for dataset, zone in missing)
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
    """FR-2, FR-3, D-7: an aligned window ending no later than the current hour, padded."""
    require_aligned(requested)
    if requested.end > current_hour:
        raise FutureEndError(
            f"--end {requested.end.isoformat()} is later than the current hour; "
            f"the latest accepted --end is {current_hour.isoformat()}"
        )
    return TimeWindow(requested.start - REPROCESSING_WINDOW, requested.end)


def _pair_plan(dataset: Dataset, zone: Zone, window: TimeWindow) -> PairPlan:
    return PairPlan(dataset=dataset, zone=zone, window=window, chunks=chunk(window))
