"""Parser of EIA bronze pages into silver rows and quarantine records (specs/002, T6b).

Pure: bytes in, values out, no I/O and no clock. The input is what bronze stores, the page
bodies of one chunk (`client.Page`); the output is what T7 (quarantine) and T8 (silver) write.
`D-n`, `FR-n` refer to `specs/002-eia-ingestion/requirements.md`, design.md "Parsing and
duplicates" describes the rules.

Rules, per chunk (all pages together, D-31):

- A row that fails its model is quarantined as `invalid_record`; the run goes on (FR-7).
- A null `value` is valid and stays `None` (D-30).
- Rows sharing a natural key and a `value_hash` collapse into one silver row (D-30).
- Rows sharing a natural key with different `value_hash`es are all quarantined, one record per
  distinct hash, as `conflicting_duplicate`, and no row of that key reaches silver.
- `period_start_utc` is the label minus one hour (D-28).

An envelope that does not validate raises `EnvelopeError` (D-30): the chunk fails, nothing is
quarantined. A row's `ValidationError` quotes the rejected input, so only field names and error
types are kept, in `QuarantineRecord.detail`. `record` is the raw record as canonical JSON, as
the quarantine table holds it (design.md, "quarantine"); it is data, never to be logged.
Quarantine deduplication on (`route`, `record_hash`) is T7's job (D-41).
"""

import hashlib
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Final, Literal

from pydantic import ValidationError

from gridcarbon.sources.eia.client import Page
from gridcarbon.sources.eia.config import FORECAST_TYPE, LABEL_FORMAT, REGION_DATA
from gridcarbon.sources.eia.models import (
    ROW_MODELS,
    FuelTypeRow,
    InterchangeRow,
    RegionRow,
    Row,
    parse_envelope,
)
from gridcarbon.sources.eia.tables import canonical_record_json, record_hash, value_hash

Reason = Literal["invalid_record", "conflicting_duplicate"]

_HOUR: Final = timedelta(hours=1)


@dataclass(frozen=True)
class SilverRow:
    """A valid, deduplicated row, ready for the silver `MERGE` (T8).

    `facets` are the two non-period key columns in the route's order: (`respondent`, `type`),
    (`respondent`, `fueltype`) or (`fromba`, `toba`). The key is `facets` plus
    `period_start_utc`, which is timezone-aware UTC.
    """

    route: str
    facets: tuple[str, str]
    period_start_utc: datetime
    value: float | None
    units: str | None
    value_hash: str

    @property
    def is_forecast(self) -> bool:
        """`type == "DF"` of `region-data` (D-4, D-21, FR-9)."""
        return self.route == REGION_DATA and self.facets[1] == FORECAST_TYPE


@dataclass(frozen=True)
class QuarantineRecord:
    """A row that must not reach silver. T7 adds `run_id` and `quarantined_at`.

    `detail` holds field names and error types only (never input values), or `None`.
    `payload_hash` and `page_offset` locate the bronze page the record came from.
    """

    route: str
    record_hash: str
    record: str
    reason: Reason
    detail: str | None
    payload_hash: str
    page_offset: int


@dataclass(frozen=True)
class ParsedChunk:
    """Result of one chunk. `rows_read` counts every row of every page, before any rule."""

    rows_read: int
    silver: tuple[SilverRow, ...] = field(default_factory=tuple)
    quarantine: tuple[QuarantineRecord, ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class _Origin:
    """A silver candidate and where it came from, kept until its key's copies are compared."""

    row: SilverRow
    record: dict[str, object]
    payload_hash: str
    page_offset: int


_Key = tuple[str, str, datetime]


def period_start_utc(label: str) -> datetime:
    """`label` (`YYYY-MM-DDTHH`, hour-ending) minus one hour, timezone-aware UTC (D-28).

    Raises `OverflowError` for the first hour of year 1, which has no previous hour.
    """
    return datetime.strptime(label, LABEL_FORMAT).replace(tzinfo=UTC) - _HOUR


def _facets(row: Row) -> tuple[str, str]:
    if isinstance(row, RegionRow):
        return (row.respondent, row.type)
    if isinstance(row, FuelTypeRow):
        return (row.respondent, row.fueltype)
    if isinstance(row, InterchangeRow):
        return (row.fromba, row.toba)
    raise TypeError("unknown row model")


def _failure_detail(error: ValidationError) -> str:
    """Field names and error types, sorted, without the input (pydantic quotes it)."""
    parts = {
        f"{'.'.join(str(part) for part in item['loc'])}:{item['type']}"
        for item in error.errors(include_input=False, include_url=False, include_context=False)
    }
    return ",".join(sorted(parts))


def _quarantine(
    route: str,
    record: dict[str, object],
    reason: Reason,
    detail: str | None,
    payload_hash: str,
    page_offset: int,
) -> QuarantineRecord:
    return QuarantineRecord(
        route=route,
        record_hash=record_hash(record),
        record=canonical_record_json(record),
        reason=reason,
        detail=detail,
        payload_hash=payload_hash,
        page_offset=page_offset,
    )


def parse_chunk(route: str, pages: Sequence[Page]) -> ParsedChunk:
    """Parse all pages of one (stream, chunk). Raises `EnvelopeError` on a bad envelope.

    Output order is deterministic: silver in order of first appearance of each key,
    quarantine with invalid records in input order, then conflicts in key order.
    """
    model = ROW_MODELS.get(route)
    if model is None:
        raise ValueError(f"unknown route: {route}")

    rows_read = 0
    invalid: list[QuarantineRecord] = []
    groups: dict[_Key, dict[str, _Origin]] = {}  # key -> value_hash -> first copy
    for page in pages:
        payload_hash = hashlib.sha256(page.body).hexdigest()
        for record in parse_envelope(page.body).response.data:
            rows_read += 1
            try:
                row = model.model_validate(record)
                started = period_start_utc(row.period)
            except ValidationError as error:
                detail = _failure_detail(error)
                invalid.append(
                    _quarantine(route, record, "invalid_record", detail, payload_hash, page.offset)
                )
                continue
            except OverflowError:
                invalid.append(
                    _quarantine(
                        route,
                        record,
                        "invalid_record",
                        "period:out_of_range",
                        payload_hash,
                        page.offset,
                    )
                )
                continue
            facets = _facets(row)
            silver = SilverRow(
                route=route,
                facets=facets,
                period_start_utc=started,
                value=row.value,
                units=row.units,
                value_hash=value_hash(row.value, row.units),
            )
            copies = groups.setdefault((*facets, started), {})
            copies.setdefault(silver.value_hash, _Origin(silver, record, payload_hash, page.offset))

    merged: list[SilverRow] = []
    conflicts: list[QuarantineRecord] = []
    for copies in groups.values():
        if len(copies) == 1:
            merged.append(next(iter(copies.values())).row)
            continue
        conflicts.extend(
            _quarantine(
                route, o.record, "conflicting_duplicate", None, o.payload_hash, o.page_offset
            )
            for o in copies.values()
        )
    return ParsedChunk(rows_read, tuple(merged), (*invalid, *conflicts))
