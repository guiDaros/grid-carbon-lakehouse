"""UTC time windows for `--start` / `--end` (FR-6).

A window is the half-open interval `[start, end)`, so adjacent windows neither
overlap nor leave a gap.

Bounds are not required to fall on an hour or any other boundary here. Each source
adapter checks a window against its own resolution: EIA rejects a bound that is not
on an exact UTC hour, without rounding it (specs/002, D-23).
"""

import re
from dataclasses import dataclass
from datetime import UTC, datetime

# `datetime.fromisoformat` alone is too lenient: it accepts any date-time separator,
# reads the ISO-8601 half hour "12.5" as half a second past 12:00, reads the offset
# "+01:99" as +02:39 and drops digits beyond microseconds. This gate fixes the shape;
# `fromisoformat` then checks the calendar and clock values.
_ISO_DATE_TIME = re.compile(
    r"""
    # Calendar or week date.
    [0-9]{4} (?: -?[0-9]{2}-?[0-9]{2} | -?W[0-9]{2}-?[0-9] )
    # Separator: `T`, or a space as RFC 3339 allows.
    [T ]
    # Time: a decimal fraction only on seconds, at most to the microsecond.
    [0-9]{2} (?: :?[0-9]{2} (?: :?[0-9]{2} (?: [.,][0-9]{1,6} )? )? )?
    # Optional here, so that a missing offset gets its own error message.
    (?: Z | [+-] (?: [01][0-9] | 2[0-3] ) (?: :?[0-5][0-9] )? )?
    """,
    re.VERBOSE,
)
_EXAMPLES = "2024-01-31T00:00:00Z or 2024-01-31T01:00:00+01:00"


class WindowError(ValueError):
    """A window bound is invalid; the message names `--start` and/or `--end`."""


@dataclass(frozen=True)
class TimeWindow:
    """Half-open interval `[start, end)` with both bounds in UTC.

    Accepts any timezone-aware datetimes and converts them to UTC.
    """

    start: datetime
    end: datetime

    def __post_init__(self) -> None:
        start = _to_utc("--start", self.start, self.start.isoformat())
        end = _to_utc("--end", self.end, self.end.isoformat())
        if start >= end:
            raise WindowError(
                "--start must be earlier than --end (end is exclusive), "
                f"got --start {start.isoformat()} and --end {end.isoformat()}"
            )
        # The dataclass is frozen, so plain assignment is not available.
        object.__setattr__(self, "start", start)
        object.__setattr__(self, "end", end)

    def __contains__(self, instant: datetime) -> bool:
        """Whether `start <= instant < end`. A naive `instant` raises `TypeError`."""
        return self.start <= instant < self.end


def parse_window(start: str, end: str) -> TimeWindow:
    """Build a window from the text of `--start` and `--end`.

    Each value is an ISO-8601 date-time followed by `Z` or a UTC offset. A space may
    replace the `T` between date and time (RFC 3339). Raises `WindowError`.
    """
    return TimeWindow(_parse_instant("--start", start), _parse_instant("--end", end))


def _parse_instant(argument: str, value: str) -> datetime:
    if _ISO_DATE_TIME.fullmatch(value):
        try:
            parsed = datetime.fromisoformat(value)
        except ValueError:
            pass  # well-formed but impossible, e.g. month 13
        else:
            return _to_utc(argument, parsed, value)
    raise WindowError(
        f"{argument} {value!r} is not a valid ISO-8601 date-time, expected e.g. {_EXAMPLES}"
    )


def _to_utc(argument: str, instant: datetime, shown: str) -> datetime:
    """Convert `instant` to UTC; `shown` is how error messages quote it."""
    if instant.utcoffset() is None:
        raise WindowError(f"{argument} {shown!r} has no UTC offset, expected e.g. {_EXAMPLES}")
    try:
        return instant.astimezone(UTC)
    except OverflowError:
        # E.g. year 1 with a positive offset falls before the first representable instant.
        raise WindowError(f"{argument} {shown!r} is out of the supported range in UTC") from None
