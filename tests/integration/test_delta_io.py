"""`delta_io` writes and reads on local roots and Azurite (specs/002 T3a, T3b).

Runs on the `storage_root` fixture: a local path, a local path with a space, and `az://`.
"""

import secrets
from datetime import UTC, date, datetime

import pytest
from arro3.core import Array, DataType, Field, Table
from arro3.core import Schema as ArrowSchema
from deltalake import DeltaTable, QueryBuilder, Schema
from deltalake import Field as DeltaField
from deltalake.schema import PrimitiveType

from gridcarbon.config import Settings
from gridcarbon.delta_io import (
    MergeCounts,
    SourceSchemaError,
    TableMismatchError,
    Update,
    any_distinct,
    append,
    create_if_missing,
    merge,
    retry_on_conflict,
)
from gridcarbon.delta_io import read_rows as read_table
from gridcarbon.sources.eia.config import OPS_COMMIT_ATTEMPTS
from gridcarbon.storage import (
    MIN_READER_VERSION,
    MIN_WRITER_VERSION,
    Layer,
    Source,
    delta_storage_options,
    table_uri,
)

pytestmark = pytest.mark.integration

SCHEMA = Schema(
    [
        DeltaField("id", PrimitiveType("string"), nullable=False),
        DeltaField("at", PrimitiveType("timestamp"), nullable=False),
        DeltaField("day", PrimitiveType("date"), nullable=False),
    ]
)
PARTITION_BY = ["day"]
_UTC_MICROS = DataType.timestamp("us", tz="UTC")
_STRING = DataType.string()
# 2026-12-01T23:59:59.123456Z and 2026-12-02T00:00:01.123456Z, as epoch microseconds and days.
ROWS = [("a", 1_796_169_599_123_456, 20_788), ("b", 1_796_169_601_123_456, 20_789)]


def arrow_table(id_type: DataType = _STRING, rows: list[tuple[str, int, int]] = ROWS) -> Table:
    return Table.from_arrays(
        [
            Array([row[0] for row in rows], DataType.string()).cast(id_type),
            Array([row[1] for row in rows], DataType.int64()).cast(_UTC_MICROS),
            Array([row[2] for row in rows], DataType.int32()).cast(DataType.date32()),
        ],
        schema=ArrowSchema(
            [
                Field("id", id_type, nullable=False),
                Field("at", _UTC_MICROS, nullable=False),
                Field("day", DataType.date32(), nullable=False),
            ]
        ),
    )


def read_rows(table: DeltaTable) -> list[tuple[str, int, int]]:
    result = (
        QueryBuilder()
        .register("t", table)
        .execute(
            "SELECT id, arrow_cast(at, 'Int64') AS at, arrow_cast(day, 'Int32') AS day "
            "FROM t ORDER BY id"
        )
        .read_all()
    )
    columns = [result.column(name).to_pylist() for name in ("id", "at", "day")]
    return list(zip(*columns, strict=True))


@pytest.fixture
def uri(storage_root: str) -> str:
    """A table that does not exist yet; unique, as the Azurite container is shared."""
    return table_uri(storage_root, Layer.BRONZE, Source.EIA, f"delta_io_{secrets.token_hex(8)}")


def open_table(uri: str, settings: Settings) -> DeltaTable:
    return DeltaTable(uri, storage_options=delta_storage_options(uri, settings).get_secret_value())


def test_create_if_missing_twice_creates_once_with_the_pinned_protocol(
    uri: str, settings: Settings
) -> None:
    create_if_missing(uri, SCHEMA, settings, PARTITION_BY)

    again = create_if_missing(uri, SCHEMA, settings, PARTITION_BY)

    assert again.version() == 0
    assert len(list(open_table(uri, settings).history())) == 1
    protocol = again.protocol()
    assert (protocol.min_reader_version, protocol.min_writer_version) == (
        MIN_READER_VERSION,
        MIN_WRITER_VERSION,
    )
    assert protocol.reader_features is None
    assert protocol.writer_features is None
    assert again.metadata().partition_columns == PARTITION_BY


def test_partitioned_append_round_trips_and_keeps_the_protocol(
    uri: str, settings: Settings
) -> None:
    append(create_if_missing(uri, SCHEMA, settings, PARTITION_BY), arrow_table())

    reopened = create_if_missing(uri, SCHEMA, settings, PARTITION_BY)
    assert reopened.version() == 1
    assert read_rows(reopened) == ROWS
    partitions = sorted({file_uri.split("/")[-2] for file_uri in reopened.file_uris()})
    assert partitions == ["day=2026-12-01", "day=2026-12-02"]
    assert reopened.protocol().min_writer_version == MIN_WRITER_VERSION
    assert reopened.protocol().writer_features is None


def test_append_with_another_schema_writes_nothing(uri: str, settings: Settings) -> None:
    table = create_if_missing(uri, SCHEMA, settings, PARTITION_BY)

    with pytest.raises(SourceSchemaError, match="column id has type"):
        append(table, arrow_table(DataType.large_string()))

    assert open_table(uri, settings).version() == 0


def test_existing_table_with_other_partitions_is_rejected(uri: str, settings: Settings) -> None:
    create_if_missing(uri, SCHEMA, settings, PARTITION_BY)

    with pytest.raises(TableMismatchError, match="partition columns"):
        create_if_missing(uri, SCHEMA, settings)

    assert open_table(uri, settings).version() == 0


# --- MERGE, conflict retry and reads (T3b) --------------------------------------------------

KEYS = ["id", "at"]
UPDATE_DAY = Update({"day": "source.day"}, when=any_distinct("day"))
# "a" with another day, "b" unchanged, "c" new.
CHANGES = [("a", ROWS[0][1], 20_790), ROWS[1], ("c", ROWS[1][1], 20_789)]


def test_merge_upserts_once_and_a_rerun_adds_no_commit(uri: str, settings: Settings) -> None:
    create_if_missing(uri, SCHEMA, settings)
    merge(open_table(uri, settings), arrow_table(), KEYS, UPDATE_DAY)

    first = merge(open_table(uri, settings), arrow_table(rows=CHANGES), KEYS, UPDATE_DAY)
    before = open_table(uri, settings)
    again = merge(open_table(uri, settings), arrow_table(rows=CHANGES), KEYS, UPDATE_DAY)

    after = open_table(uri, settings)
    assert first == MergeCounts(source_rows=3, inserted=1, updated=1)
    assert again == MergeCounts(source_rows=3, inserted=0, updated=0)
    assert after.version() == before.version() == 2
    assert sorted(after.file_uris()) == sorted(before.file_uris())
    assert read_rows(after) == CHANGES
    assert after.protocol().min_writer_version == MIN_WRITER_VERSION
    assert after.protocol().writer_features is None


def test_insert_only_merge_rerun_inserts_nothing(uri: str, settings: Settings) -> None:
    create_if_missing(uri, SCHEMA, settings)

    first = merge(open_table(uri, settings), arrow_table(), KEYS)
    again = merge(open_table(uri, settings), arrow_table(), KEYS)

    assert (first.inserted, again.inserted, again.updated) == (2, 0, 0)
    assert open_table(uri, settings).version() == 1


def test_read_rows_returns_utc_datetimes_and_dates(uri: str, settings: Settings) -> None:
    create_if_missing(uri, SCHEMA, settings, PARTITION_BY)
    append(open_table(uri, settings), arrow_table())

    rows = sorted(read_table(open_table(uri, settings)), key=lambda row: str(row["id"]))

    assert rows[0] == {
        "id": "a",
        "at": datetime(2026, 12, 1, 23, 59, 59, 123456, tzinfo=UTC),
        "day": date(2026, 12, 1),
    }
    assert [row["id"] for row in rows] == ["a", "b"]


def test_a_stale_merge_conflicts_and_is_retried_on_a_new_handle(
    uri: str, settings: Settings
) -> None:
    create_if_missing(uri, SCHEMA, settings)
    merge(open_table(uri, settings), arrow_table(), KEYS)
    handles: list[int] = []

    def write() -> MergeCounts:
        table = open_table(uri, settings)
        handles.append(table.version())
        if len(handles) == 1:  # another writer commits after we opened the table
            other = arrow_table(rows=[("a", ROWS[0][1], 20_791)])
            merge(open_table(uri, settings), other, KEYS, UPDATE_DAY)
        return merge(table, arrow_table(rows=CHANGES), KEYS, UPDATE_DAY)

    counts = retry_on_conflict(write, attempts=OPS_COMMIT_ATTEMPTS)

    assert handles == [1, 2]
    assert (counts.inserted, counts.updated) == (1, 1)
    assert read_rows(open_table(uri, settings)) == CHANGES
