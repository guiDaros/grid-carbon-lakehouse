"""Bronze append, quarantine and silver `MERGE` of EIA ingestion (specs/002, T7 and T8).

All Delta writes go through `gridcarbon.delta_io` (ADR-0009).
`D-n`, `FR-n` and `AC-n` refer to `specs/002-eia-ingestion/requirements.md`; the table
layouts are in design.md "Data contracts".

- Bronze: one row per page, the body exactly as received (strict UTF-8 text, which encodes
  back to the same bytes), appended on every run: duplicates are expected (FR-5, ADR-0005).
  `params` comes from `requests.request_params`, which never holds the API key.
- Quarantine: insert-only `MERGE` on (`route`, `record_hash`) after the records are
  deduplicated on that key (D-41), so that a rerun adds nothing (AC-18).
- Silver: one unpartitioned table per route, `MERGE` on the route's two facet columns plus
  `period_start_utc` (FR-8, D-22). A new key is inserted with `revision_count` 0 and
  `first_seen_at` = `last_updated_at` = the run time; a matched row is updated only when its
  `value_hash` differs (NULL-safe), and then `revision_count` grows by one. An unchanged row
  is not touched, so a rerun adds no commit (D-32, AC-5, AC-20).
- `check_quarantine_share` is the pure quarantine-rate guard of D-51. Where it runs in the
  write order (after quarantine, before silver) is the orchestration's job (T10a).

Timestamps are timezone-aware UTC. Arrow columns are built from integers, as `arro3` cannot
convert `datetime` or `date` (`delta_io` module docstring, D-34).
"""

import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from fractions import Fraction
from typing import Final

from arro3.core import Array, DataType, Table
from deltalake import DeltaTable, Schema
from deltalake import Field as DeltaField
from deltalake.schema import PrimitiveType

from gridcarbon.config import Settings
from gridcarbon.delta_io import MergeCounts, Update, any_distinct, append, create_if_missing, merge
from gridcarbon.sources.eia.client import Page
from gridcarbon.sources.eia.config import (
    FUEL_TYPE_DATA,
    INTERCHANGE_DATA,
    PAGE_LENGTH,
    QUARANTINE_MAX_SHARE,
    REGION_DATA,
    ROUTE_FACETS,
)
from gridcarbon.sources.eia.parser import QuarantineRecord, SilverRow
from gridcarbon.sources.eia.planner import Stream
from gridcarbon.sources.eia.requests import request_params
from gridcarbon.storage import Layer, Source, table_uri
from gridcarbon.windows import TimeWindow

SOURCE_NAME: Final = "eia"
HTTP_OK: Final = 200
BRONZE_PARTITION_BY: Final[tuple[str, ...]] = ("ingestion_date",)
QUARANTINE_KEYS: Final[tuple[str, ...]] = ("route", "record_hash")

PERIOD_COLUMN: Final = "period_start_utc"
# D-22: one silver table per route.
SILVER_DATASETS: Final[Mapping[str, str]] = {
    REGION_DATA: "region_hourly",
    FUEL_TYPE_DATA: "fuel_type_hourly",
    INTERCHANGE_DATA: "interchange_hourly",
}

_EPOCH: Final = datetime(1970, 1, 1, tzinfo=UTC)
_EPOCH_DATE: Final = date(1970, 1, 1)
_MICROSECOND: Final = timedelta(microseconds=1)
_UTC_MICROS: Final = DataType.timestamp("us", tz="UTC")


def _string(name: str, *, nullable: bool = False) -> DeltaField:
    return DeltaField(name, PrimitiveType("string"), nullable=nullable)


BRONZE_SCHEMA: Final = Schema(
    [
        _string("source"),
        _string("run_id"),
        _string("route"),
        _string("params"),
        DeltaField("page_offset", PrimitiveType("long"), nullable=False),
        DeltaField("http_status", PrimitiveType("integer"), nullable=False),
        _string("payload"),
        _string("payload_hash"),
        DeltaField("requested_start", PrimitiveType("timestamp"), nullable=True),
        DeltaField("requested_end", PrimitiveType("timestamp"), nullable=True),
        DeltaField("effective_start", PrimitiveType("timestamp"), nullable=False),
        DeltaField("effective_end", PrimitiveType("timestamp"), nullable=False),
        DeltaField("ingested_at", PrimitiveType("timestamp"), nullable=False),
        DeltaField("ingestion_date", PrimitiveType("date"), nullable=False),
    ]
)

QUARANTINE_SCHEMA: Final = Schema(
    [
        _string("route"),
        _string("record_hash"),
        _string("record"),
        _string("reason"),
        _string("detail", nullable=True),
        _string("run_id"),
        _string("payload_hash"),
        DeltaField("page_offset", PrimitiveType("long"), nullable=False),
        DeltaField("quarantined_at", PrimitiveType("timestamp"), nullable=False),
    ]
)


class QuarantineShareError(Exception):
    """Too large a share of a chunk was quarantined (D-51, AC-28).

    Holds the route and the counts only, never a record.
    """

    def __init__(self, route: str, rows_read: int, quarantined: int) -> None:
        percent = 100 * quarantined / rows_read
        super().__init__(
            f"{route}: {quarantined} of {rows_read} records read were quarantined "
            f"({percent:.1f}%), above the {QUARANTINE_MAX_SHARE:.0%} limit"
        )
        self.route = route
        self.rows_read = rows_read
        self.quarantined = quarantined


@dataclass(frozen=True)
class RunWindows:
    """The windows of a run, as stored in bronze. `requested` is `None` in a regular run."""

    requested: TimeWindow | None
    effective: TimeWindow


def table_name(route: str) -> str:
    """`region-data` -> `region_data`: the snake_case dataset name `table_uri` requires."""
    return route.replace("-", "_")


def bronze_uri(root: str, route: str) -> str:
    return table_uri(root, Layer.BRONZE, Source.EIA, f"{table_name(route)}_pages")


def quarantine_uri(root: str, route: str) -> str:
    return table_uri(root, Layer.QUARANTINE, Source.EIA, table_name(route))


def open_bronze(root: str, route: str, settings: Settings) -> DeltaTable:
    """The bronze table of `route`, created (partitioned by `ingestion_date`) if missing."""
    return create_if_missing(
        bronze_uri(root, route), BRONZE_SCHEMA, settings, list(BRONZE_PARTITION_BY)
    )


def open_quarantine(root: str, route: str, settings: Settings) -> DeltaTable:
    """The quarantine table of `route`, created if missing."""
    return create_if_missing(quarantine_uri(root, route), QUARANTINE_SCHEMA, settings)


# --- D-51 guard -------------------------------------------------------------------------


def check_quarantine_share(route: str, rows_read: int, quarantined: int) -> None:
    """Raise `QuarantineShareError` if `quarantined` is above `QUARANTINE_MAX_SHARE` of `rows_read`.

    Pure. `quarantined` is the number of quarantine records the parser returned (invalid
    records and conflicting duplicates), before the D-41 deduplication. Exactly at the limit
    passes; zero rows read passes. The comparison is exact (a `Fraction` of the constant's
    decimal text), because `0.05 * 60` is not exactly 3 in floating point.
    """
    if rows_read < 0 or quarantined < 0:
        raise ValueError("counts must not be negative")
    if quarantined > Fraction(str(QUARANTINE_MAX_SHARE)) * rows_read:
        raise QuarantineShareError(route, rows_read, quarantined)


# --- bronze -----------------------------------------------------------------------------


def _micros(instant: datetime) -> int:
    return (instant - _EPOCH) // _MICROSECOND


def _timestamps(values: Sequence[datetime | None]) -> Array:
    return Array(
        [None if value is None else _micros(value) for value in values], DataType.int64()
    ).cast(_UTC_MICROS)


def _strings(values: Sequence[str | None]) -> Array:
    return Array(list(values), DataType.string())


def _longs(values: Sequence[int]) -> Array:
    return Array(list(values), DataType.int64())


def _table(schema: Schema, columns: list[Array]) -> Table:
    """Arrow table in the order, types and nullability of the Delta `schema`."""
    arrow = schema.to_arrow()
    fields = [arrow.field(index) for index in range(len(arrow))]
    return Table.from_arrays(
        [column.cast(field.type) for column, field in zip(columns, fields, strict=True)],
        schema=arrow,
    )


def _aware_utc(name: str, instant: datetime) -> datetime:
    if instant.tzinfo is None or instant.utcoffset() != timedelta(0):
        raise ValueError(f"{name} must be a timezone-aware UTC datetime")
    return instant


def bronze_table(
    run_id: str,
    stream: Stream,
    chunk: TimeWindow,
    pages: Sequence[Page],
    windows: RunWindows,
    ingested_at: datetime,
    *,
    length: int = PAGE_LENGTH,
) -> Table:
    """One bronze row per page of `chunk`; pure.

    `payload` is the body decoded as strict UTF-8 (`UnicodeDecodeError` otherwise: the
    envelope check has already refused such a body). `length` is the page length the pages
    were requested with. Nothing here receives the API key.
    """
    _aware_utc("ingested_at", ingested_at)
    count = len(pages)
    params = [
        json.dumps(
            sorted(request_params(stream, chunk, offset=page.offset, length=length)),
            separators=(",", ":"),
            ensure_ascii=True,
        )
        for page in pages
    ]
    requested = windows.requested
    day = (ingested_at.date() - _EPOCH_DATE).days
    columns = [
        _strings([SOURCE_NAME] * count),
        _strings([run_id] * count),
        _strings([stream.route] * count),
        _strings(params),
        _longs([page.offset for page in pages]),
        Array([HTTP_OK] * count, DataType.int32()),
        _strings([page.body.decode("utf-8") for page in pages]),
        _strings([hashlib.sha256(page.body).hexdigest() for page in pages]),
        _timestamps([requested.start if requested else None] * count),
        _timestamps([requested.end if requested else None] * count),
        _timestamps([windows.effective.start] * count),
        _timestamps([windows.effective.end] * count),
        _timestamps([ingested_at] * count),
        Array([day] * count, DataType.int32()),
    ]
    return _table(BRONZE_SCHEMA, columns)


def append_bronze(
    table: DeltaTable,
    run_id: str,
    stream: Stream,
    chunk: TimeWindow,
    pages: Sequence[Page],
    windows: RunWindows,
    ingested_at: datetime,
    *,
    length: int = PAGE_LENGTH,
) -> int:
    """Append all pages of a chunk to bronze in one commit; returns the number of pages.

    Not idempotent by design: a rerun appends again (design.md, "Idempotency").
    """
    data = bronze_table(run_id, stream, chunk, pages, windows, ingested_at, length=length)
    append(table, data)
    return data.num_rows


# --- quarantine -------------------------------------------------------------------------


def deduplicate_quarantine(records: Sequence[QuarantineRecord]) -> list[QuarantineRecord]:
    """Keep the first record of each (`route`, `record_hash`), in input order (D-41).

    The same invalid record can come from two pages, or twice from one page; `merge`
    refuses a source that repeats its key (D-40).
    """
    first: dict[tuple[str, str], QuarantineRecord] = {}
    for record in records:
        first.setdefault((record.route, record.record_hash), record)
    return list(first.values())


def quarantine_table(
    records: Sequence[QuarantineRecord], run_id: str, quarantined_at: datetime
) -> Table:
    """The quarantine rows for `records`, as given (no deduplication); pure."""
    _aware_utc("quarantined_at", quarantined_at)
    count = len(records)
    columns = [
        _strings([r.route for r in records]),
        _strings([r.record_hash for r in records]),
        _strings([r.record for r in records]),
        _strings([r.reason for r in records]),
        _strings([r.detail for r in records]),
        _strings([run_id] * count),
        _strings([r.payload_hash for r in records]),
        _longs([r.page_offset for r in records]),
        _timestamps([quarantined_at] * count),
    ]
    return _table(QUARANTINE_SCHEMA, columns)


def merge_quarantine(
    table: DeltaTable,
    records: Sequence[QuarantineRecord],
    run_id: str,
    quarantined_at: datetime,
) -> MergeCounts:
    """Insert the records not yet in quarantine; known (`route`, `record_hash`) stay as they are.

    `run_id` and `quarantined_at` are those of the first run that saw a record. Nothing is
    written, and no commit added, when `records` is empty or all are known.
    """
    unique = deduplicate_quarantine(records)
    if not unique:
        return MergeCounts(source_rows=0, inserted=0, updated=0)
    return merge(table, quarantine_table(unique, run_id, quarantined_at), QUARANTINE_KEYS)


# --- silver -----------------------------------------------------------------------------


def silver_keys(route: str) -> tuple[str, str, str]:
    """The `MERGE` key of a route's silver table: its two facet columns and the hour."""
    facets = ROUTE_FACETS[route]
    return (facets[0], facets[1], PERIOD_COLUMN)


def silver_schema(route: str) -> Schema:
    """Delta schema of a route's silver table (design.md, "Silver").

    Only `region-data` has `is_forecast` (FR-9); the other routes have no forecast.
    """
    first, second, period = silver_keys(route)
    fields = [
        _string(first),
        _string(second),
        DeltaField(period, PrimitiveType("timestamp"), nullable=False),
        DeltaField("value", PrimitiveType("double"), nullable=True),
        _string("units", nullable=True),
    ]
    if route == REGION_DATA:
        fields.append(DeltaField("is_forecast", PrimitiveType("boolean"), nullable=False))
    fields += [
        _string("value_hash"),
        DeltaField("first_seen_at", PrimitiveType("timestamp"), nullable=False),
        DeltaField("last_updated_at", PrimitiveType("timestamp"), nullable=False),
        DeltaField("revision_count", PrimitiveType("integer"), nullable=False),
        _string("last_run_id"),
    ]
    return Schema(fields)


# What a revision changes: the business columns, the change time, the counter and the run.
# `first_seen_at` and the key never change; `is_forecast` follows from the key.
_REVISION: Final = Update(
    {
        "value": "source.value",
        "units": "source.units",
        "value_hash": "source.value_hash",
        "last_updated_at": "source.last_updated_at",
        "revision_count": "target.revision_count + 1",
        "last_run_id": "source.last_run_id",
    },
    # The hash covers `value` and `units` and tells NULL from a number (D-19).
    when=any_distinct("value_hash"),
)


def silver_uri(root: str, route: str) -> str:
    return table_uri(root, Layer.SILVER, Source.EIA, SILVER_DATASETS[route])


def open_silver(root: str, route: str, settings: Settings) -> DeltaTable:
    """The silver table of `route`, created (unpartitioned) if missing."""
    return create_if_missing(silver_uri(root, route), silver_schema(route), settings)


def silver_table(route: str, rows: Sequence[SilverRow], run_id: str, run_at: datetime) -> Table:
    """The source of the silver `MERGE`: every row as a new one, so counters start at zero; pure.

    A row that turns out to exist is updated from this source by the `MERGE` (`_REVISION`),
    which keeps its `first_seen_at`. Raises `ValueError` for a row of another route or a
    `run_at` that is not timezone-aware UTC.
    """
    _aware_utc("run_at", run_at)
    if any(row.route != route for row in rows):
        raise ValueError(f"every row must be of route {route}")
    count = len(rows)
    columns = [
        _strings([row.facets[0] for row in rows]),
        _strings([row.facets[1] for row in rows]),
        _timestamps([_aware_utc(PERIOD_COLUMN, row.period_start_utc) for row in rows]),
        Array([row.value for row in rows], DataType.float64()),
        _strings([row.units for row in rows]),
    ]
    if route == REGION_DATA:
        columns.append(Array([row.is_forecast for row in rows], DataType.bool()))
    columns += [
        _strings([row.value_hash for row in rows]),
        _timestamps([run_at] * count),
        _timestamps([run_at] * count),
        Array([0] * count, DataType.int32()),
        _strings([run_id] * count),
    ]
    return _table(silver_schema(route), columns)


def merge_silver(
    table: DeltaTable, route: str, rows: Sequence[SilverRow], run_id: str, run_at: datetime
) -> MergeCounts:
    """Upsert `rows` into the silver `table` of `route` (FR-8).

    New keys are inserted; a matched key is updated only if its `value_hash` differs, and
    keeps `first_seen_at`. `rows` come from one parsed chunk, unique per key (D-40 refuses
    otherwise). Nothing is written, and no commit added, if `rows` is empty or nothing
    changed. `run_at` is the time stored in `last_updated_at` of inserts and revisions.
    """
    if not rows:
        return MergeCounts(source_rows=0, inserted=0, updated=0)
    data = silver_table(route, rows, run_id, run_at)
    return merge(table, data, silver_keys(route), _REVISION)
