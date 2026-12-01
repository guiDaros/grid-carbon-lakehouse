"""A small table with a natural key, shared by the storage spike tests (specs/001)."""

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Any  # MERGE metrics are an untyped mapping in delta-rs

import duckdb
from arro3.core import Array, DataType, Table
from arro3.core import Field as ArrowField
from arro3.core import Schema as ArrowSchema
from deltalake import (
    CommitProperties,
    DeltaTable,
    Field,
    QueryBuilder,
    Schema,
    write_deltalake,
)
from deltalake.schema import PrimitiveType

from gridcarbon.config import Settings
from gridcarbon.storage import create_table, delta_storage_options

SCHEMA = Schema(
    [
        Field("region", PrimitiveType("string"), nullable=False),
        Field("ts", PrimitiveType("timestamp"), nullable=False),  # Delta `timestamp` is UTC
        Field("demand_mw", PrimitiveType("double"), nullable=True),
    ]
)

# (region, UTC hour, value). The key is (region, ts).
Row = tuple[str, datetime, float | None]

_HOUR = datetime(2026, 1, 1, 12, 0, 0, 123456, tzinfo=UTC)  # microseconds must survive
_NEXT_HOUR = _HOUR + timedelta(hours=1)

INITIAL: list[Row] = [("ciso", _HOUR, 100.5), ("erco", _HOUR, None)]
# Against INITIAL: one changed value, one unchanged NULL, one new key.
CHANGES: list[Row] = [("ciso", _HOUR, 101.5), ("erco", _HOUR, None), ("ciso", _NEXT_HOUR, 99.0)]
MERGED: list[Row] = [("ciso", _HOUR, 101.5), ("ciso", _NEXT_HOUR, 99.0), ("erco", _HOUR, None)]

_MATCH = "target.region = source.region AND target.ts = source.ts"
# Without it, delta-rs rewrites every matched row, changed or not (see SQ-5).
ONLY_CHANGED_ROWS = "target.demand_mw IS DISTINCT FROM source.demand_mw"

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_MICROSECOND = timedelta(microseconds=1)
_UTC_MICROS = DataType.timestamp("us", tz="UTC")
_ARROW_SCHEMA = ArrowSchema(
    [
        ArrowField("region", DataType.string(), nullable=False),
        ArrowField("ts", _UTC_MICROS, nullable=False),
        ArrowField("demand_mw", DataType.float64(), nullable=True),
    ]
)


def arrow_table(rows: Sequence[Row]) -> Table:
    # arro3 cannot build timestamps from `datetime`, only cast them from integers.
    micros = [(ts - _EPOCH) // _MICROSECOND for _, ts, _ in rows]
    return Table.from_arrays(
        [
            Array([region for region, _, _ in rows], DataType.string()),
            Array(micros, DataType.int64()).cast(_UTC_MICROS),
            Array([value for _, _, value in rows], DataType.float64()),
        ],
        schema=_ARROW_SCHEMA,
    )


def row_from_micros(region: str, micros: int, value: float | None) -> Row:
    return (region, _EPOCH + micros * _MICROSECOND, value)


def open_table(uri: str, settings: Settings) -> DeltaTable:
    """A fresh handle, as a new run of a command would get."""
    return DeltaTable(uri, storage_options=delta_storage_options(uri, settings).get_secret_value())


def create_with_rows(uri: str, settings: Settings, rows: Sequence[Row]) -> None:
    create_table(uri, SCHEMA, settings)
    write_deltalake(
        uri,
        arrow_table(rows),
        mode="append",
        storage_options=delta_storage_options(uri, settings).get_secret_value(),
    )


def merge(
    uri: str, settings: Settings, rows: Sequence[Row], update_when: str | None = ONLY_CHANGED_ROWS
) -> dict[str, Any]:
    """Upsert `rows` on the natural key and return the metrics of the MERGE."""
    return merge_into(open_table(uri, settings), rows, update_when)


def merge_into(
    table: DeltaTable,
    rows: Sequence[Row],
    update_when: str | None = ONLY_CHANGED_ROWS,
    commit_properties: CommitProperties | None = None,
) -> dict[str, Any]:
    """`merge` from the version an already open handle has loaded."""
    merger = table.merge(
        arrow_table(rows),
        _MATCH,
        source_alias="source",
        target_alias="target",
        commit_properties=commit_properties,
    )
    return (
        merger.when_matched_update_all(predicate=update_when)
        .when_not_matched_insert_all()
        .execute()
    )


def read_rows(uri: str, settings: Settings) -> list[Row]:
    """The current table contents read by delta-rs, ordered by key."""
    result = (
        QueryBuilder()
        .register("t", open_table(uri, settings))
        # Integers: converting UTC timestamps to `datetime` needs `tzdata` on Windows.
        .execute(
            "SELECT region, arrow_cast(ts, 'Int64') AS micros, demand_mw FROM t ORDER BY region, ts"
        )
        .read_all()
    )
    columns = [result.column(name).to_pylist() for name in ("region", "micros", "demand_mw")]
    return [row_from_micros(*values) for values in zip(*columns, strict=True)]


def scan(connection: duckdb.DuckDBPyConnection, location: str) -> list[Row]:
    """The table contents read by DuckDB's `delta_scan`, ordered by key."""
    # epoch_us: fetching TIMESTAMPTZ as `datetime` needs `tzdata` on Windows.
    result = connection.execute(
        "SELECT region, epoch_us(ts), demand_mw FROM delta_scan(?) ORDER BY region, ts",
        [location],
    ).fetchall()
    return [row_from_micros(*values) for values in result]
