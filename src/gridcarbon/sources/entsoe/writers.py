"""Bronze append, quarantine tables and silver `MERGE` of ENTSO-E ingestion (specs/003, T6a, T6b).

All Delta writes go through `gridcarbon.delta_io` (ADR-0009). `D-n`, `FR-n` and `AC-n` refer to
`specs/003-entsoe-ingestion/requirements.md`; the layouts are in design.md "Data contracts".

- Bronze: one row per HTTP 200 response, `<dataset>_pages`, append-only (FR-6). `payload` is the
  body as strict UTF-8 text, which encodes back to the bytes received; httpx has already removed
  the `Content-Encoding: gzip` that ENTSO-E sends (D-34), so `payload_hash` is the SHA-256 of the
  decoded bytes the parser later reads. `params` is `requests.request_params` as sorted JSON pairs;
  it never holds the token (D-12). A bronze row is written for every response that passes the
  transport checks, no-data acknowledgements and bodies that later fail the chunk included (D-22).
- Quarantine: the shared table and `MERGE` of `gridcarbon.quarantine`; this module only says where
  the table is.
- Silver: one unpartitioned table per dataset, `MERGE` on the key of D-33 (`zone` and
  `period_start_utc` and `resolution` always; `psr_type` and `direction` for generation;
  `sequence` for prices). A new key is inserted with `revision_count` 0 and
  `first_seen_at` = `last_updated_at` = the run time; a matched row is updated only when its
  `value_hash` differs, and then `revision_count` grows by one. An unchanged row is not touched, so
  a rerun adds no commit (FR-13, NFR-7).

Timestamps are timezone-aware UTC. Arrow columns are built from integers (`arrow.py`).
"""

import hashlib
import json
from collections.abc import Callable, Mapping, Sequence
from datetime import date, datetime
from typing import Final

from arro3.core import Array, DataType, Table
from deltalake import DeltaTable, Schema
from deltalake import Field as DeltaField
from deltalake.schema import PrimitiveType

from gridcarbon.arrow import aware_utc, longs, string_field, strings, table_from, timestamps
from gridcarbon.config import Settings
from gridcarbon.delta_io import MergeCounts, Update, any_distinct, append, create_if_missing, merge
from gridcarbon.quarantine import QUARANTINE_SCHEMA
from gridcarbon.sources.entsoe.config import (
    ACTUAL_LOAD,
    DAY_AHEAD_PRICE,
    GENERATION_BY_TYPE,
    SOURCE,
    Dataset,
    Zone,
)
from gridcarbon.sources.entsoe.parser import SilverRow
from gridcarbon.sources.entsoe.requests import request_params
from gridcarbon.storage import Layer, Source, table_uri
from gridcarbon.windows import TimeWindow

HTTP_OK: Final = 200
BRONZE_PARTITION_BY: Final[tuple[str, ...]] = ("ingestion_date",)

PERIOD_COLUMN: Final = "period_start_utc"

# D-33: the key of each silver table, in column order. Always the zone, the start and the
# resolution; then what tells two series of one dataset apart.
SILVER_KEYS: Final[Mapping[str, tuple[str, ...]]] = {
    ACTUAL_LOAD: ("zone", PERIOD_COLUMN, "resolution"),
    GENERATION_BY_TYPE: ("zone", "psr_type", "direction", PERIOD_COLUMN, "resolution"),
    DAY_AHEAD_PRICE: ("zone", "sequence", PERIOD_COLUMN, "resolution"),
}

_TEXT_COLUMNS: Final[Mapping[str, Callable[[SilverRow], str]]] = {
    "zone": lambda row: row.zone,
    "psr_type": lambda row: row.psr_type,
    "direction": lambda row: row.direction,
    "sequence": lambda row: row.sequence,
    "resolution": lambda row: row.resolution,
}

_EPOCH_DATE: Final = date(1970, 1, 1)

# The columns of spec 002's bronze, in the same order (design.md "Data contracts").
BRONZE_SCHEMA: Final = Schema(
    [
        string_field("source"),
        string_field("run_id"),
        string_field("route"),
        string_field("params"),
        DeltaField("page_offset", PrimitiveType("long"), nullable=False),
        DeltaField("http_status", PrimitiveType("integer"), nullable=False),
        string_field("payload"),
        string_field("payload_hash"),
        DeltaField("requested_start", PrimitiveType("timestamp"), nullable=True),
        DeltaField("requested_end", PrimitiveType("timestamp"), nullable=True),
        DeltaField("effective_start", PrimitiveType("timestamp"), nullable=False),
        DeltaField("effective_end", PrimitiveType("timestamp"), nullable=False),
        DeltaField("ingested_at", PrimitiveType("timestamp"), nullable=False),
        DeltaField("ingestion_date", PrimitiveType("date"), nullable=False),
    ]
)


def bronze_uri(root: str, dataset: Dataset) -> str:
    return table_uri(root, Layer.BRONZE, Source.ENTSOE, f"{dataset.name}_pages")


def quarantine_uri(root: str, dataset: Dataset) -> str:
    return table_uri(root, Layer.QUARANTINE, Source.ENTSOE, dataset.name)


def silver_uri(root: str, dataset: Dataset) -> str:
    return table_uri(root, Layer.SILVER, Source.ENTSOE, dataset.name)


def open_bronze(root: str, dataset: Dataset, settings: Settings) -> DeltaTable:
    """The bronze table of `dataset`, created (partitioned by `ingestion_date`) if missing."""
    return create_if_missing(
        bronze_uri(root, dataset), BRONZE_SCHEMA, settings, list(BRONZE_PARTITION_BY)
    )


def open_quarantine(root: str, dataset: Dataset, settings: Settings) -> DeltaTable:
    """The quarantine table of `dataset`, created if missing."""
    return create_if_missing(quarantine_uri(root, dataset), QUARANTINE_SCHEMA, settings)


def open_silver(root: str, dataset: Dataset, settings: Settings) -> DeltaTable:
    """The silver table of `dataset`, created (unpartitioned) if missing."""
    return create_if_missing(silver_uri(root, dataset), silver_schema(dataset), settings)


# --- bronze -----------------------------------------------------------------------------


def bronze_table(
    run_id: str,
    dataset: Dataset,
    zone: Zone,
    chunk: TimeWindow,
    body: bytes,
    requested: TimeWindow | None,
    effective: TimeWindow,
    ingested_at: datetime,
) -> Table:
    """The one bronze row of a response; pure.

    `payload` is `body` as strict UTF-8 (`UnicodeDecodeError` otherwise: the run checks this
    before bronze, D-22). `requested` is `None` in a regular run; `effective` is the run's window.
    Nothing here receives the token.
    """
    aware_utc("ingested_at", ingested_at)
    params = json.dumps(
        sorted(request_params(dataset, zone, chunk)), separators=(",", ":"), ensure_ascii=True
    )
    columns = [
        strings([SOURCE]),
        strings([run_id]),
        strings([dataset.name]),
        strings([params]),
        longs([0]),
        Array([HTTP_OK], DataType.int32()),
        strings([body.decode("utf-8")]),
        strings([hashlib.sha256(body).hexdigest()]),
        timestamps([requested.start if requested else None]),
        timestamps([requested.end if requested else None]),
        timestamps([effective.start]),
        timestamps([effective.end]),
        timestamps([ingested_at]),
        Array([(ingested_at.date() - _EPOCH_DATE).days], DataType.int32()),
    ]
    return table_from(BRONZE_SCHEMA, columns)


def append_bronze(
    table: DeltaTable,
    run_id: str,
    dataset: Dataset,
    zone: Zone,
    chunk: TimeWindow,
    body: bytes,
    requested: TimeWindow | None,
    effective: TimeWindow,
    ingested_at: datetime,
) -> int:
    """Append the response of a chunk to bronze in one commit; returns the rows written (1).

    Not idempotent by design: a rerun appends again (design.md "Idempotency").
    """
    data = bronze_table(run_id, dataset, zone, chunk, body, requested, effective, ingested_at)
    append(table, data)
    return data.num_rows


# --- silver -----------------------------------------------------------------------------


def silver_keys(dataset: Dataset) -> tuple[str, ...]:
    """The `MERGE` key of a dataset's silver table (D-33)."""
    return SILVER_KEYS[dataset.name]


def silver_schema(dataset: Dataset) -> Schema:
    """Delta schema of a dataset's silver table (design.md "Silver").

    Every column is NOT NULL: a row without a value is quarantined, never stored.
    """
    fields: list[DeltaField] = []
    for column in silver_keys(dataset):
        if column == PERIOD_COLUMN:
            fields.append(DeltaField(column, PrimitiveType("timestamp"), nullable=False))
        else:
            fields.append(string_field(column))
    fields += [
        DeltaField("value", PrimitiveType("double"), nullable=False),
        string_field("units"),
        string_field("value_hash"),
        DeltaField("first_seen_at", PrimitiveType("timestamp"), nullable=False),
        DeltaField("last_updated_at", PrimitiveType("timestamp"), nullable=False),
        DeltaField("revision_count", PrimitiveType("integer"), nullable=False),
        string_field("last_run_id"),
    ]
    return Schema(fields)


# What a revision changes: the business columns, the change time, the counter and the run.
# `first_seen_at` and the key never change.
_REVISION: Final = Update(
    {
        "value": "source.value",
        "units": "source.units",
        "value_hash": "source.value_hash",
        "last_updated_at": "source.last_updated_at",
        "revision_count": "target.revision_count + 1",
        "last_run_id": "source.last_run_id",
    },
    # The hash covers `value` and `units` (FR-13).
    when=any_distinct("value_hash"),
)


def silver_table(
    dataset: Dataset, rows: Sequence[SilverRow], run_id: str, run_at: datetime
) -> Table:
    """The source of the silver `MERGE`: every row as a new one, so counters start at zero; pure.

    A row that turns out to exist is updated from this source by the `MERGE` (`_REVISION`), which
    keeps its `first_seen_at`. Raises `ValueError` for a `run_at` that is not timezone-aware UTC,
    and for a row that names a series column its table does not have (for example a `sequence` in
    `actual_load`): the table would otherwise merge two series into one key.
    """
    aware_utc("run_at", run_at)
    keys = silver_keys(dataset)
    for column, read in _TEXT_COLUMNS.items():
        if column not in keys and any(read(row) != "" for row in rows):
            raise ValueError(f"{dataset.name} has no {column} column, but a row names one")
    count = len(rows)
    columns: list[Array] = [
        timestamps([aware_utc(PERIOD_COLUMN, row.period_start_utc) for row in rows])
        if column == PERIOD_COLUMN
        else strings([_TEXT_COLUMNS[column](row) for row in rows])
        for column in keys
    ]
    columns += [
        Array([row.value for row in rows], DataType.float64()),
        strings([row.units for row in rows]),
        strings([row.value_hash for row in rows]),
        timestamps([run_at] * count),
        timestamps([run_at] * count),
        Array([0] * count, DataType.int32()),
        strings([run_id] * count),
    ]
    return table_from(silver_schema(dataset), columns)


def merge_silver(
    table: DeltaTable, dataset: Dataset, rows: Sequence[SilverRow], run_id: str, run_at: datetime
) -> MergeCounts:
    """Upsert `rows` into the silver `table` of `dataset` (FR-7, FR-13).

    New keys are inserted; a matched key is updated only if its `value_hash` differs, and keeps
    `first_seen_at`. `rows` come from one parsed chunk, unique per key (the parser guarantees it;
    `delta_io.merge` refuses otherwise). Nothing is written, and no commit added, if `rows` is
    empty or nothing changed. `run_at` is stored in `last_updated_at` of inserts and revisions.
    """
    if not rows:
        return MergeCounts(source_rows=0, inserted=0, updated=0)
    data = silver_table(dataset, rows, run_id, run_at)
    return merge(table, data, silver_keys(dataset), _REVISION)
