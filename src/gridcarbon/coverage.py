"""Source-neutral window checks and coverage-advance rule (specs/002 and specs/003, D-14).

Pure: no I/O, no clock, no storage. Moved unchanged from `gridcarbon.sources.eia.planner` so that
`ops` and every source share one rule. `D-n` refers to `specs/002-eia-ingestion/requirements.md`.

A window is `[start, end)` in physical UTC hours, each hour named by its start.
"""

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
