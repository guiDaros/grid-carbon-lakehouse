"""Source-neutral window checks and coverage-advance rule (specs/002 and specs/003, D-14).

Pure: no I/O, no clock, no storage. Moved unchanged from `gridcarbon.sources.eia.planner` so that
`ops` and every source share one rule. `D-n` refers to `specs/002-eia-ingestion/requirements.md`.
The window rules of a regular run and a backfill, and `coverage_chunk`, moved here from the
source planners (specs/004, D-15).

A window is `[start, end)` in physical UTC hours, each hour named by its start.
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Final

from gridcarbon.windows import TimeWindow

# One physical hour: the label offset (D-28) and the coverage contiguity step (D-38).
HOUR: Final = timedelta(hours=1)


class PlanError(ValueError):
    """A run cannot be planned; nothing may be requested or written."""


class NaiveDatetimeError(PlanError):
    """A datetime handed to the planner has no UTC offset."""


class MisalignedBoundError(PlanError):
    """A window bound is not on an exact UTC hour (D-23)."""


class FutureEndError(PlanError):
    """A backfill `--end` is later than now floored to the hour (D-39)."""


class MissingCoverageError(PlanError):
    """A configured (route, respondent) has no coverage watermark (D-29, D-37)."""


class GapTooLargeError(PlanError):
    """The regular-run gap exceeds `MAX_GAP` (D-29, D-37)."""


class Mode(StrEnum):
    """Run mode, as stored in `ops.pipeline_runs.mode`."""

    REGULAR = "regular"
    BACKFILL = "backfill"


@dataclass(frozen=True)
class Stream:
    """One kind of request (design.md "Terms"); only realised streams have watermarks."""

    route: str
    forecast: bool


class AdvanceOutcome(StrEnum):
    """Result of the coverage-advance rule (D-38)."""

    ADVANCED = "advanced"
    UNCHANGED = "unchanged"
    DISJOINT = "disjoint"


@dataclass(frozen=True)
class CoverageAdvance:
    """New `covered_through` and why; unchanged values equal the current one."""

    outcome: AdvanceOutcome
    covered_through: datetime


def floor_hour(instant: datetime) -> datetime:
    """`instant` in UTC, truncated to the hour. Raises `NaiveDatetimeError` if naive."""
    utc = require_utc("now", instant)
    return utc.replace(minute=0, second=0, microsecond=0)


def split(window: TimeWindow, size: timedelta) -> tuple[TimeWindow, ...]:
    """Split `window` into contiguous slices of at most `size`, oldest first."""
    chunks: list[TimeWindow] = []
    start = window.start
    while start < window.end:
        end = min(start + size, window.end)
        chunks.append(TimeWindow(start, end))
        start = end
    return tuple(chunks)


def advance(window: TimeWindow, current: datetime | None) -> CoverageAdvance:
    """Coverage-advance rule (D-38) for a chunk whose silver `MERGE` succeeded.

    The candidate is the chunk's last hour. With no `current`, it is taken. A chunk that
    starts after `current + 1h` is disjoint and leaves `current`. Otherwise the result is the
    larger of the two, so coverage never regresses.
    """
    require_aligned(window)
    candidate = window.end - HOUR
    if current is None:
        return CoverageAdvance(AdvanceOutcome.ADVANCED, candidate)
    current = require_hour("covered_through", current)
    if window.start > current + HOUR:
        return CoverageAdvance(AdvanceOutcome.DISJOINT, current)
    if candidate > current:
        return CoverageAdvance(AdvanceOutcome.ADVANCED, candidate)
    return CoverageAdvance(AdvanceOutcome.UNCHANGED, current)


def regular_window(
    end: datetime,
    coverage: Mapping[tuple[str, str], datetime],
    pairs: Sequence[tuple[str, str]],
    *,
    reprocessing: timedelta,
    max_gap: timedelta,
) -> TimeWindow:
    """D-29, D-37, D-38: start from the least-covered pair, re-pulling at least `reprocessing`.

    `pairs` are the source's configured (route, respondent) pairs; `end` is a whole hour.
    """
    missing = [pair for pair in pairs if pair not in coverage]
    if missing:
        names = ", ".join(f"{route}/{respondent}" for route, respondent in missing)
        raise MissingCoverageError(
            f"no coverage watermark for {names}; run a backfill with --start and --end first"
        )
    base = min(require_hour("covered_through", coverage[pair]) for pair in pairs)
    gap = end - (base + HOUR)
    if gap > max_gap:
        raise GapTooLargeError(
            f"coverage ends at {base.isoformat()}, {gap} before {end.isoformat()}, more than "
            f"{max_gap}; run a backfill with --start {(base + HOUR).isoformat()}"
        )
    return TimeWindow(min(base + HOUR, end - reprocessing), end)


def backfill_window(
    requested: TimeWindow, current_hour: datetime, *, reprocessing: timedelta
) -> TimeWindow:
    """D-17, D-23, D-39: an aligned window ending no later than the current hour, padded."""
    require_aligned(requested)
    if requested.end > current_hour:
        raise FutureEndError(
            f"--end {requested.end.isoformat()} is later than the current hour; "
            f"the latest accepted --end is {current_hour.isoformat()}"
        )
    return TimeWindow(requested.start - reprocessing, requested.end)


def coverage_chunk(window: TimeWindow, end: datetime) -> TimeWindow | None:
    """The part of chunk `window` before the run's `end`, for the watermark call; else `None`.

    `covered_through` is then never later than `end - 1h` (specs/003, FR-14, D-16). A chunk
    starting at or after `end` (a horizon beyond the window) makes no call.
    """
    require_aligned(window)
    require_hour("end", end)
    if window.start >= end:
        return None
    return TimeWindow(window.start, min(window.end, end))


def require_aligned(window: TimeWindow) -> None:
    require_hour("--start", window.start)
    require_hour("--end", window.end)


def require_hour(name: str, instant: datetime) -> datetime:
    """`instant` in UTC; raises unless it is aware and on an exact hour (D-23)."""
    utc = require_utc(name, instant)
    if utc != utc.replace(minute=0, second=0, microsecond=0):
        raise MisalignedBoundError(f"{name} {utc.isoformat()} is not on an exact UTC hour (D-23)")
    return utc


def require_utc(name: str, instant: datetime) -> datetime:
    if instant.utcoffset() is None:
        raise NaiveDatetimeError(f"{name} {instant.isoformat()} has no UTC offset")
    return instant.astimezone(UTC)
