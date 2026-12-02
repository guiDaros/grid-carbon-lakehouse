"""SQ-4: does a DuckDB result keep its types through Arrow and a delta-rs `MERGE`?

DuckDB hands its result to delta-rs through the Arrow C stream interface, without
pyarrow. The question is about types, not storage, so the tables are local (`az://`
writes are SQ-1, `delta_scan` on Azurite is SQ-2). dbt is not involved here: it runs the
same DuckDB, and its project comes later in T11.

What holds: with the target's exact types, the instant and microseconds of a UTC
timestamp (whatever the session time zone), decimals and strings come back unchanged.
What does not: delta-rs casts a source column of another type to the target type without
telling, and some of those casts change the value. The publish step must therefore check
the source schema before merging (see docs/spikes/001-findings.md).
"""

from collections.abc import Iterator
from pathlib import Path
from typing import Any  # MERGE metrics are an untyped mapping in delta-rs

import duckdb
import pytest
from arro3.core import DataType, RecordBatchReader, Table
from deltalake import DeltaTable, Field, QueryBuilder, Schema
from deltalake.exceptions import DeltaError
from deltalake.schema import PrimitiveType

from gridcarbon.config import Settings
from gridcarbon.storage import Layer, create_table, table_uri

from .test_spike_sq6 import assert_pinned_protocol

pytestmark = pytest.mark.integration

SCHEMA = Schema(
    [
        Field("region", PrimitiveType("string"), nullable=False),
        Field("ts", PrimitiveType("timestamp"), nullable=False),
        Field("price", PrimitiveType("decimal(10,2)"), nullable=True),
        Field("label", PrimitiveType("string"), nullable=True),
    ]
)

# Microseconds since the epoch of 2026-01-01 12:00:00.123456 UTC.
_MICROS = 1_767_268_800_123_456
_TS = "TIMESTAMPTZ '2026-01-01 12:00:00.123456+00'"

# A DuckDB query with the target's exact types, as a gold model with a contract gives.
# Extremes of DECIMAL(10,2), a NULL decimal, non-ASCII text, and '' next to NULL.
# The SQL in this module is built from its own constants only, never from input.
_LABEL = "S\u00e3o Paulo \u2013 \u65e5\u672c"  # Latin-1, punctuation (en dash), CJK
_EXACT_QUERY = f"""
SELECT * FROM (VALUES
    ('ciso', {_TS}, 99999999.99::DECIMAL(10,2), '{_LABEL}'),
    ('erco', {_TS}, -99999999.99::DECIMAL(10,2), ''),
    ('pjm', {_TS} + INTERVAL 1 HOUR, NULL::DECIMAL(10,2), NULL)
) AS t(region, ts, price, label)
"""  # noqa: S608 - constants only, see above
# Values as read back: (region, ts in microseconds, price as text, label).
_EXACT_ROWS = [
    ("ciso", _MICROS, "99999999.99", _LABEL),
    ("erco", _MICROS, "-99999999.99", ""),
    ("pjm", _MICROS + 3_600_000_000, None, None),
]

_MATCH = "target.region = source.region AND target.ts = source.ts"
# Only changed rows are updated, so that a rerun writes nothing (as in SQ-5). The
# parentheses are required: delta-rs 1.7.0 parses `a IS DISTINCT FROM b OR c` as
# `a IS DISTINCT FROM (b OR c)`.
_ONLY_CHANGED_ROWS = (
    "(target.price IS DISTINCT FROM source.price) OR (target.label IS DISTINCT FROM source.label)"
)

TableRow = tuple[str, int, str | None, str | None]


@pytest.fixture
def target(tmp_path: Path, settings: Settings) -> str:
    uri = table_uri(str(tmp_path / "lake"), Layer.GOLD, None, "spike_round_trip")
    create_table(uri, SCHEMA, settings)
    return uri


@pytest.fixture(params=["UTC", "America/Sao_Paulo"])
def connection(request: pytest.FixtureRequest) -> Iterator[duckdb.DuckDBPyConnection]:
    """DuckDB labels exported TIMESTAMPTZ columns with its session time zone."""
    with duckdb.connect() as connection:
        connection.execute(f"SET TimeZone = '{request.param}'")
        yield connection


def to_arrow(connection: duckdb.DuckDBPyConnection, query: str) -> Table:
    """DuckDB → Arrow through the C stream interface: no pyarrow needed."""
    return RecordBatchReader.from_arrow(connection.sql(query)).read_all()


def merge(uri: str, source: Table) -> dict[str, Any]:
    return (
        DeltaTable(uri)
        .merge(source, _MATCH, source_alias="source", target_alias="target")
        .when_matched_update_all(predicate=_ONLY_CHANGED_ROWS)
        .when_not_matched_insert_all()
        .execute()
    )


def read_rows(uri: str) -> list[TableRow]:
    # Integers and text: converting UTC timestamps or decimals to Python objects can
    # depend on `tzdata` (Windows) or on float rounding; these cannot.
    result = (
        QueryBuilder()
        .register("t", DeltaTable(uri))
        .execute(
            "SELECT region, arrow_cast(ts, 'Int64') AS micros, "
            "arrow_cast(price, 'Utf8') AS price, label FROM t ORDER BY region, ts"
        )
        .read_all()
    )
    columns = [result.column(name).to_pylist() for name in ("region", "micros", "price", "label")]
    return list(zip(*columns, strict=True))


def test_duckdb_exports_the_session_time_zone_and_exact_types(
    connection: duckdb.DuckDBPyConnection,
) -> None:
    source = to_arrow(connection, _EXACT_QUERY)
    session_zone = connection.execute("SELECT current_setting('TimeZone')").fetchone()

    assert session_zone is not None
    assert source.schema.field("ts").type == DataType.timestamp("us", tz=session_zone[0])
    assert source.schema.field("price").type == DataType.decimal128(10, 2)
    assert source.schema.field("region").type == DataType.string()
    assert source.schema.field("label").type == DataType.string()


def test_round_trip_keeps_values_types_and_protocol(
    target: str, connection: duckdb.DuckDBPyConnection
) -> None:
    metrics = merge(target, to_arrow(connection, _EXACT_QUERY))

    assert metrics["num_target_rows_inserted"] == 3
    # Same instant and microseconds even when the label is America/Sao_Paulo.
    assert read_rows(target) == _EXACT_ROWS
    table = DeltaTable(target)
    assert [field.type for field in table.schema().fields] == [
        field.type for field in SCHEMA.fields
    ]
    assert_pinned_protocol(table)


def test_rerunning_the_round_trip_changes_nothing(
    target: str, connection: duckdb.DuckDBPyConnection
) -> None:
    merge(target, to_arrow(connection, _EXACT_QUERY))
    first = DeltaTable(target)

    metrics = merge(target, to_arrow(connection, _EXACT_QUERY))

    second = DeltaTable(target)
    assert read_rows(target) == _EXACT_ROWS
    assert metrics["num_target_rows_inserted"] == metrics["num_target_rows_updated"] == 0
    assert second.version() == first.version()
    assert sorted(second.file_uris()) == sorted(first.file_uris())


def test_a_wider_decimal_that_fits_is_cast_without_change(
    target: str, connection: duckdb.DuckDBPyConnection
) -> None:
    """`SUM` widens DECIMAL(10,2) to DECIMAL(38,2); same scale, so no value changes."""
    source = to_arrow(
        connection,
        f"SELECT 'ciso' AS region, {_TS} AS ts, SUM(x) AS price, 'a' AS label "  # noqa: S608
        "FROM (VALUES (1.25::DECIMAL(10,2)), (2.50::DECIMAL(10,2))) AS v(x)",
    )
    assert source.schema.field("price").type == DataType.decimal128(38, 2)

    merge(target, source)

    assert read_rows(target) == [("ciso", _MICROS, "3.75", "a")]


# Each of these is a wrong type in the source that delta-rs accepts, changing the value.
@pytest.mark.parametrize(
    ("price", "ts", "stored"),
    [
        pytest.param("12.345::DECIMAL(10,3)", _TS, ("12.35", _MICROS), id="decimal rounded"),
        pytest.param("0.1::DOUBLE + 0.2::DOUBLE", _TS, ("0.30", _MICROS), id="double cast"),
        pytest.param(
            "NULL::DECIMAL(10,2)",
            # Meant as 12:00 in São Paulo (15:00 UTC), stored as 12:00 UTC.
            "TIMESTAMP '2026-01-01 12:00:00.123456'",
            (None, _MICROS),
            id="naive timestamp read as UTC",
        ),
    ],
)
def test_delta_rs_silently_casts_a_mismatched_source(
    target: str, price: str, ts: str, stored: tuple[str | None, int]
) -> None:
    """Why the publish step must check the source schema: MERGE does not."""
    with duckdb.connect() as connection:
        connection.execute("SET TimeZone = 'America/Sao_Paulo'")
        source = to_arrow(
            connection, f"SELECT 'ciso' AS region, {ts} AS ts, {price} AS price, 'a' AS label"
        )

    merge(target, source)

    value, micros = stored
    assert read_rows(target) == [("ciso", micros, value, "a")]


@pytest.mark.parametrize(
    ("query", "error", "message"),
    [
        pytest.param(
            f"SELECT 'ciso' AS region, {_TS} AS ts, "
            "100000000.00::DECIMAL(38,2) AS price, 'a' AS label",
            ValueError,
            "too large to store",
            id="decimal overflow",
        ),
        pytest.param(
            f"SELECT NULL::VARCHAR AS region, {_TS} AS ts, "
            "1.00::DECIMAL(10,2) AS price, 'a' AS label",
            DeltaError,
            "non-nullable column `region`",
            id="null key",
        ),
    ],
)
def test_impossible_values_fail_and_write_nothing(
    target: str, query: str, error: type[Exception], message: str
) -> None:
    with duckdb.connect() as connection:
        source = to_arrow(connection, query)

    with pytest.raises(error, match=message):
        merge(target, source)

    assert DeltaTable(target).version() == 0
    assert read_rows(target) == []
