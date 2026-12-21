"""Pure window planner for Open-Meteo ingestion (specs/004, design.md "Planner").

No I/O, no clock, no storage: `now` and the coverage watermarks are passed in. `D-n`, `FR-n`
refer to `specs/004-openmeteo-ingestion/requirements.md`.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime

from gridcarbon.coverage import (
    Mode,
    PlanError,
    backfill_window,
    floor_hour,
    regular_window,
    split,
)
from gridcarbon.sources.openmeteo.config import (
    CHUNK_SIZE,
    EARLIEST_START,
    FORECAST_HORIZON,
    MAX_GAP,
    REPROCESSING_WINDOW,
    WEATHER_HOURLY,
    ZONES,
    Zone,
)
from gridcarbon.windows import TimeWindow


class TooEarlyStartError(PlanError):
    """A backfill `--start` is before the earliest date accepted (D-23)."""


@dataclass(frozen=True)
class ZonePlan:
    """The request chunks of one zone, oldest first."""

    zone: Zone
    chunks: tuple[TimeWindow, ...]


@dataclass(frozen=True)
class Plan:
    """A planned run. `requested` is `None` in a regular run.

    `effective.end` is the run's end: coverage never passes it (D-7), while a regular run's
    chunk reaches `FORECAST_HORIZON` further.
    """

    mode: Mode
    requested: TimeWindow | None
    effective: TimeWindow
    zones: tuple[ZonePlan, ...]


def plan(
    requested: TimeWindow | None,
    now: datetime,
    coverage: Mapping[tuple[str, str], datetime],
) -> Plan:
    """Plan a run: backfill if `requested` is given, otherwise a regular run (FR-3 to FR-5).

    `coverage` maps (dataset, zone) to `covered_through`. Pairs that are not configured are
    ignored. A backfill does not read it.
    """
    current_hour = floor_hour(now)
    if requested is None:
        mode = Mode.REGULAR
        effective = regular_window(
            current_hour,
            coverage,
            [(WEATHER_HOURLY, zone.name) for zone in ZONES],
            reprocessing=REPROCESSING_WINDOW,
            max_gap=MAX_GAP,
        )
        # One request per zone, over the past and the horizon together.
        chunks: tuple[TimeWindow, ...] = (
            TimeWindow(effective.start, effective.end + FORECAST_HORIZON),
        )
    else:
        mode = Mode.BACKFILL
        if requested.start < EARLIEST_START:
            raise TooEarlyStartError(
                f"--start {requested.start.isoformat()} is before {EARLIEST_START.isoformat()}, "
                "the earliest date with every variable for every zone"
            )
        effective = backfill_window(requested, current_hour, reprocessing=REPROCESSING_WINDOW)
        chunks = split(effective, CHUNK_SIZE)
    return Plan(mode, requested, effective, tuple(ZonePlan(zone, chunks) for zone in ZONES))
