"""Bronze append, quarantine table and silver `MERGE` of Open-Meteo ingestion (specs/004, T6a, T6b).

All Delta writes go through `gridcarbon.delta_io` (ADR-0009). `D-n`, `FR-n` and `AC-n` refer to
`specs/004-openmeteo-ingestion/requirements.md`; the layouts are in design.md "Data contracts".

- Bronze: one row per HTTP 200 response, `weather_hourly_pages`, append-only (FR-7). `payload` is
  the body as strict UTF-8 text, which encodes back to the bytes received. `params` is
  `requests.request_params` as sorted JSON pairs; there is no key to leak (D-12). The host is not a
  column: `requested_start` is null exactly in a regular run (Forecast host).
- Quarantine: the shared table and `MERGE` of `gridcarbon.quarantine`; this module only says where
  the table is.
- Silver: `weather_hourly`, unpartitioned, `MERGE` on (`zone`, `period_start_utc`). A new key is
  inserted with `revision_count` 0 and `first_seen_at` = `last_updated_at` = the run time; a matched
  row is updated only when its `value_hash` differs, and then `revision_count` grows by one. An
  unchanged row is not touched, so a rerun adds no commit (FR-12, NFR-7).

Timestamps are timezone-aware UTC. Arrow columns are built from integers (`arrow.py`).
"""

import hashlib
import json
from collections.abc import Sequence
from datetime import date, datetime
from typing import Final

from arro3.core import Array, DataType, Table
from deltalake import DeltaTable, Schema
from deltalake import Field as DeltaField
from deltalake.schema import PrimitiveType

from gridcarbon.arrow import aware_utc, longs, string_field, strings, table_from, timestamps
from gridcarbon.bronze import BRONZE_PARTITION_BY, BRONZE_SCHEMA, HTTP_OK
from gridcarbon.config import Settings
from gridcarbon.delta_io import MergeCounts, Update, any_distinct, append, create_if_missing, merge
from gridcarbon.quarantine import QUARANTINE_SCHEMA
from gridcarbon.sources.openmeteo.config import VARIABLE_NAMES, WEATHER_HOURLY, Zone
from gridcarbon.sources.openmeteo.parser import SilverRow
from gridcarbon.sources.openmeteo.requests import request_params
from gridcarbon.storage import Layer, Source, table_uri
from gridcarbon.windows import TimeWindow

PERIOD_COLUMN: Final = "period_start_utc"
SILVER_KEYS: Final[tuple[str, ...]] = ("zone", PERIOD_COLUMN)
UNIT_COLUMNS: Final[tuple[str, ...]] = tuple(f"{name}_unit" for name in VARIABLE_NAMES)

SILVER_SCHEMA: Final = Schema(
    [
        string_field("zone"),
        DeltaField(PERIOD_COLUMN, PrimitiveType("timestamp"), nullable=False),
        *(DeltaField(name, PrimitiveType("double"), nullable=False) for name in VARIABLE_NAMES),
        *(string_field(name) for name in UNIT_COLUMNS),
        string_field("value_hash"),
        DeltaField("first_seen_at", PrimitiveType("timestamp"), nullable=False),
        DeltaField("last_updated_at", PrimitiveType("timestamp"), nullable=False),
        DeltaField("revision_count", PrimitiveType("integer"), nullable=False),
        string_field("last_run_id"),
    ]
)

# What a revision changes: the values and units (rewritten together), the change time, the
# counter and the run. `first_seen_at` and the key never change.
_REVISION: Final = Update(
    {
        **{name: f"source.{name}" for name in (*VARIABLE_NAMES, *UNIT_COLUMNS)},
        "value_hash": "source.value_hash",
        "last_updated_at": "source.last_updated_at",
        "revision_count": "target.revision_count + 1",
        "last_run_id": "source.last_run_id",
    },
    # The hash covers the five values and five units (D-11).
    when=any_distinct("value_hash"),
)

_EPOCH_DATE: Final = date(1970, 1, 1)


def bronze_uri(root: str) -> str:
    return table_uri(root, Layer.BRONZE, Source.OPENMETEO, f"{WEATHER_HOURLY}_pages")


def quarantine_uri(root: str) -> str:
    return table_uri(root, Layer.QUARANTINE, Source.OPENMETEO, WEATHER_HOURLY)


def silver_uri(root: str) -> str:
    return table_uri(root, Layer.SILVER, Source.OPENMETEO, WEATHER_HOURLY)


def open_bronze(root: str, settings: Settings) -> DeltaTable:
    """The bronze table, created (partitioned by `ingestion_date`) if missing."""
    return create_if_missing(bronze_uri(root), BRONZE_SCHEMA, settings, list(BRONZE_PARTITION_BY))


def open_quarantine(root: str, settings: Settings) -> DeltaTable:
    """The quarantine table, created if missing."""
    return create_if_missing(quarantine_uri(root), QUARANTINE_SCHEMA, settings)


def open_silver(root: str, settings: Settings) -> DeltaTable:
    """The silver table, created (unpartitioned) if missing."""
    return create_if_missing(silver_uri(root), SILVER_SCHEMA, settings)


# --- bronze -----------------------------------------------------------------------------


def bronze_table(
    run_id: str,
    zone: Zone,
    chunk: TimeWindow,
    body: bytes,
    requested: TimeWindow | None,
    effective: TimeWindow,
    ingested_at: datetime,
) -> Table:
    """The one bronze row of a response; pure.

    `payload` is `body` as strict UTF-8 (`UnicodeDecodeError` otherwise: the run checks this
    before bronze, FR-6). `requested` is `None` in a regular run; `effective` is the run's window.
    """
    aware_utc("ingested_at", ingested_at)
    params = json.dumps(
        sorted(request_params(zone, chunk)), separators=(",", ":"), ensure_ascii=True
    )
    columns = [
        strings([Source.OPENMETEO.value]),
        strings([run_id]),
        strings([WEATHER_HOURLY]),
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
    data = bronze_table(run_id, zone, chunk, body, requested, effective, ingested_at)
    append(table, data)
    return data.num_rows


# --- silver -----------------------------------------------------------------------------


def silver_table(rows: Sequence[SilverRow], run_id: str, run_at: datetime) -> Table:
    """The source of the silver `MERGE`: every row as a new one, so counters start at zero; pure.

    A row that turns out to exist is updated from this source by the `MERGE` (`_REVISION`), which
    keeps its `first_seen_at`. Raises `ValueError` for a time that is not timezone-aware UTC.
    """
    aware_utc("run_at", run_at)
    count = len(rows)
    columns: list[Array] = [
        strings([row.zone for row in rows]),
        timestamps([aware_utc(PERIOD_COLUMN, row.period_start_utc) for row in rows]),
    ]
    columns += [
        Array([row.values[index] for row in rows], DataType.float64())
        for index in range(len(VARIABLE_NAMES))
    ]
    columns += [strings([row.units[index] for row in rows]) for index in range(len(UNIT_COLUMNS))]
    columns += [
        strings([row.value_hash for row in rows]),
        timestamps([run_at] * count),
        timestamps([run_at] * count),
        Array([0] * count, DataType.int32()),
        strings([run_id] * count),
    ]
    return table_from(SILVER_SCHEMA, columns)


def merge_silver(
    table: DeltaTable, rows: Sequence[SilverRow], run_id: str, run_at: datetime
) -> MergeCounts:
    """Upsert `rows` into the silver `table` (FR-12).

    New keys are inserted; a matched key is updated only if its `value_hash` differs, and keeps
    `first_seen_at`. `rows` come from one parsed chunk, unique per key (the parser guarantees it;
    `delta_io.merge` refuses otherwise). Nothing is written, and no commit added, if `rows` is
    empty or nothing changed.
    """
    if not rows:
        return MergeCounts(source_rows=0, inserted=0, updated=0)
    return merge(table, silver_table(rows, run_id, run_at), SILVER_KEYS, _REVISION)
