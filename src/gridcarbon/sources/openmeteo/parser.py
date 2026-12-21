"""Parser of an Open-Meteo bronze body into silver rows and quarantine records (specs/004, T5).

Pure: the bytes of one bronze body in, values out; no I/O, no clock. `D-n`, `FR-n` refer to
`specs/004-openmeteo-ingestion/requirements.md`; design.md "Parsing" describes the rules.

The response first (FR-9). Any violation raises `ParseError` and the chunk fails; nothing is
quarantined: strict UTF-8, a JSON object without `error`, `utc_offset_seconds` 0, `time` and the
five variables with equal lengths, the expected unit strings, and times that are consecutive
whole hours spanning the request window.

Rows second. A row is one hour `T` of the window (D-9): the instant variables of source time `T`
and the radiation of `T + 1h`, which is a mean over the preceding hour. So the last source time of
a response yields no row. An hour with any `null` is skipped and counted, not stored and not
quarantined (D-10). A value that is not a finite number in its range quarantines the hour.
Consecutive times are enforced, so two rows can never share a key.

`QuarantineRecord.record` is canonical JSON of the zone, both source times and the raw values
(data, never to be logged); `detail` holds field names and error types only.
"""

import hashlib
import itertools
import json
import re
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Final

from pydantic import ValidationError

from gridcarbon.coverage import HOUR, require_aligned
from gridcarbon.hashing import canonical_record_json, record_hash, row_value_hash
from gridcarbon.quarantine import QuarantineRecord
from gridcarbon.sources.openmeteo.config import (
    EXPECTED_UNITS,
    HOUR_FORMAT,
    RADIATION,
    VARIABLE_NAMES,
    WEATHER_HOURLY,
    Zone,
)
from gridcarbon.sources.openmeteo.models import Envelope, HourValues
from gridcarbon.windows import TimeWindow

_TIME: Final = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:00")
_UNITS: Final = tuple(EXPECTED_UNITS[name] for name in VARIABLE_NAMES)


class ParseError(Exception):
    """A body that must fail its chunk. Fixed text only: no body content, no parser message."""


@dataclass(frozen=True)
class SilverRow:
    """One hour of one zone, ready for the silver `MERGE` (T6b).

    `values` and `units` are in `config.VARIABLES` order. The key is `zone` and
    `period_start_utc`, which is timezone-aware UTC.
    """

    zone: str
    period_start_utc: datetime
    values: tuple[float, ...]
    units: tuple[str, ...]
    value_hash: str


@dataclass(frozen=True)
class ParsedChunk:
    """Result of one body. `rows_read` counts the hours of the window, skipped ones included."""

    rows_read: int
    rows_skipped: int
    silver: tuple[SilverRow, ...] = field(default_factory=tuple)
    quarantine: tuple[QuarantineRecord, ...] = field(default_factory=tuple)


def _envelope(body: bytes) -> Envelope:
    try:
        return Envelope.model_validate(json.loads(body.decode("utf-8")))
    except (ValueError, RecursionError) as error:
        # `ValueError` covers bad UTF-8, bad JSON and pydantic's `ValidationError`.
        error_type = type(error).__name__
    # Outside the `except` block: nothing quoting the body is chained to the error.
    raise ParseError(f"invalid response envelope ({error_type})")


def _time(value: object) -> datetime:
    if isinstance(value, str) and _TIME.fullmatch(value):
        try:
            return datetime.strptime(value, HOUR_FORMAT).replace(tzinfo=UTC)
        except ValueError:  # a shape that fits but is not a date, such as month 13
            pass
    raise ParseError("hourly.time holds something that is not a whole hour")


def _checked_times(envelope: Envelope, window: TimeWindow) -> list[datetime]:
    """Steps 2 and 3 of design.md "Parsing": offset, arrays, units and times."""
    if envelope.utc_offset_seconds != 0:
        raise ParseError("utc_offset_seconds is not 0")
    raw_times = envelope.hourly.get("time")
    if raw_times is None:
        raise ParseError("hourly.time is missing")
    for name in VARIABLE_NAMES:
        values = envelope.hourly.get(name)
        if values is None:
            raise ParseError(f"hourly.{name} is missing")
        if len(values) != len(raw_times):
            raise ParseError(f"hourly.{name} and hourly.time differ in length")
        if envelope.hourly_units.get(name) != EXPECTED_UNITS[name]:
            raise ParseError(f"hourly_units.{name} is missing or not the expected unit")

    times = [_time(value) for value in raw_times]
    if any(later - earlier != HOUR for earlier, later in itertools.pairwise(times)):
        raise ParseError("hourly.time is not consecutive hours")
    if not times or times[0] > window.start or times[-1] < window.end:
        raise ParseError("hourly.time does not span the request window")
    return times


def _failure_detail(error: ValidationError) -> str:
    """Field names and error types, sorted, without the input (pydantic quotes it)."""
    parts = {
        f"{'.'.join(str(part) for part in item['loc'])}:{item['type']}"
        for item in error.errors(include_input=False, include_url=False, include_context=False)
    }
    return ",".join(sorted(parts))


def parse_chunk(zone: Zone, window: TimeWindow, body: bytes) -> ParsedChunk:
    """Parse the body of one (zone, chunk); `window` is the chunk, as requested.

    Raises `ParseError`. Silver and quarantine are in time order.
    """
    require_aligned(window)
    envelope = _envelope(body)
    times = _checked_times(envelope, window)
    payload_hash = hashlib.sha256(body).hexdigest()

    rows_read = 0
    skipped = 0
    silver: list[SilverRow] = []
    quarantine: list[QuarantineRecord] = []
    for index, start in enumerate(times[:-1]):
        if start not in window:
            continue
        rows_read += 1
        # D-9: radiation is the mean over the hour that ends at its source time.
        raw = {
            name: envelope.hourly[name][index + 1 if name == RADIATION else index]
            for name in VARIABLE_NAMES
        }
        if any(value is None for value in raw.values()):
            skipped += 1
            continue
        try:
            hour = HourValues.model_validate(raw)
        except ValidationError as error:
            record: dict[str, object] = {
                "zone": zone.name,
                "time": envelope.hourly["time"][index],
                "radiation_time": envelope.hourly["time"][index + 1],
                **raw,
            }
            quarantine.append(
                QuarantineRecord(
                    route=WEATHER_HOURLY,
                    record_hash=record_hash(record),
                    record=canonical_record_json(record),
                    reason="invalid_record",
                    detail=_failure_detail(error),
                    payload_hash=payload_hash,
                    page_offset=0,
                )
            )
            continue
        # `+ 0.0` turns -0.0 into 0.0, so that the stored value and `value_hash` agree.
        values = tuple(getattr(hour, name) + 0.0 for name in VARIABLE_NAMES)
        silver.append(SilverRow(zone.name, start, values, _UNITS, row_value_hash(values, _UNITS)))
    return ParsedChunk(rows_read, skipped, tuple(silver), tuple(quarantine))
