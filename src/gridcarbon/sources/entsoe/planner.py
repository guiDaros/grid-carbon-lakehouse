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
    Mode,
    backfill_window,
    floor_hour,
    regular_window,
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
        effective = regular_window(
            current_hour,
            coverage,
            [(dataset.name, zone.name) for dataset in DATASETS for zone in ZONES],
            reprocessing=REPROCESSING_WINDOW,
            max_gap=MAX_GAP,
        )
        day_ahead_end = effective.end + DAY_AHEAD_HORIZON
        mode = Mode.REGULAR
    else:
        effective = backfill_window(requested, current_hour, reprocessing=REPROCESSING_WINDOW)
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


def _pair_plan(dataset: Dataset, zone: Zone, window: TimeWindow) -> PairPlan:
    return PairPlan(dataset=dataset, zone=zone, window=window, chunks=chunk(window))
