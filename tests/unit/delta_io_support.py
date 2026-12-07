"""Small tables for the `delta_io` unit tests (specs/002 T3a, T3b)."""

from datetime import UTC, date, datetime, timedelta

from arro3.core import Array, DataType, Field, Table
from arro3.core import Schema as ArrowSchema
from deltalake import DeltaTable, QueryBuilder, Schema
from deltalake import Field as DeltaField
from deltalake.schema import PrimitiveType

# Shaped like a bronze table: run metadata, a payload, a UTC timestamp, a date partition.
SCHEMA = Schema(
    [
        DeltaField("run_id", PrimitiveType("string"), nullable=False),
        DeltaField("page_offset", PrimitiveType("long"), nullable=False),
        DeltaField("value", PrimitiveType("double"), nullable=True),
        DeltaField("ingested_at", PrimitiveType("timestamp"), nullable=False),
        DeltaField("ingestion_date", PrimitiveType("date"), nullable=False),
    ]
)
PARTITION_BY = ["ingestion_date"]

UTC_MICROS = DataType.timestamp("us", tz="UTC")
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_EPOCH_DATE = date(1970, 1, 1)
_MICROSECOND = timedelta(microseconds=1)

FIELDS = [
    Field("run_id", DataType.string(), nullable=False),
    Field("page_offset", DataType.int64(), nullable=False),
    Field("value", DataType.float64(), nullable=True),
    Field("ingested_at", UTC_MICROS, nullable=False),
    Field("ingestion_date", DataType.date32(), nullable=False),
]

# (run_id, page_offset, value, ingested_at, ingestion_date)
Row = tuple[str, int, float | None, datetime, date]

AT = datetime(2026, 12, 1, 23, 59, 59, 123456, tzinfo=UTC)  # microseconds must survive
ROWS: list[Row] = [
    ("run-1", 0, 1.5, AT, AT.date()),
    ("run-1", 5000, None, AT + timedelta(seconds=2), (AT + timedelta(seconds=2)).date()),
]
# For sources that declare `value` NOT NULL.
ROWS_WITHOUT_NULLS: list[Row] = [(run, offset, 0.0, at, day) for run, offset, _, at, day in ROWS]


def micros(instant: datetime) -> int:
    return (instant - _EPOCH) // _MICROSECOND


def arrays(rows: list[Row]) -> list[Array]:
    """Columns in `FIELDS` order and types."""
    # arro3 cannot build timestamps or dates from Python objects, only cast them from integers.
    return [
        Array([row[0] for row in rows], DataType.string()),
        Array([row[1] for row in rows], DataType.int64()),
        Array([row[2] for row in rows], DataType.float64()),
        Array([micros(row[3]) for row in rows], DataType.int64()).cast(UTC_MICROS),
        Array([(row[4] - _EPOCH_DATE).days for row in rows], DataType.int32()).cast(
            DataType.date32()
        ),
    ]


def arrow_table(rows: list[Row], fields: list[Field] | None = None) -> Table:
    """`rows` as an Arrow table; `fields` (default `FIELDS`) may change types to test casts."""
    fields = fields or FIELDS
    columns = [array.cast(field.type) for array, field in zip(arrays(rows), fields, strict=True)]
    return Table.from_arrays(columns, schema=ArrowSchema(fields))


def read_rows(table: DeltaTable) -> list[Row]:
    """Table contents through delta-rs, ordered by `page_offset`."""
    result = (
        QueryBuilder()
        .register("t", table)
        # Integers: converting UTC timestamps to `datetime` needs `tzdata` on Windows.
        .execute(
            "SELECT run_id, page_offset, value, arrow_cast(ingested_at, 'Int64') AS at, "
            "arrow_cast(ingestion_date, 'Int32') AS day FROM t ORDER BY page_offset"
        )
        .read_all()
    )
    columns = [
        result.column(name).to_pylist() for name in ("run_id", "page_offset", "value", "at", "day")
    ]
    return [
        (run_id, offset, value, _EPOCH + at * _MICROSECOND, _EPOCH_DATE + timedelta(days=day))
        for run_id, offset, value, at, day in zip(*columns, strict=True)
    ]


# For `MERGE`: key (type, at), one business column, two columns of run metadata.
KEYED_SCHEMA = Schema(
    [
        DeltaField("type", PrimitiveType("string"), nullable=False),
        DeltaField("at", PrimitiveType("timestamp"), nullable=False),
        DeltaField("value", PrimitiveType("double"), nullable=True),
        DeltaField("run_id", PrimitiveType("string"), nullable=False),
        DeltaField("changes", PrimitiveType("integer"), nullable=False),
    ]
)
KEYS = ["type", "at"]

KEYED_FIELDS = [
    Field("type", DataType.string(), nullable=False),
    Field("at", UTC_MICROS, nullable=False),
    Field("value", DataType.float64(), nullable=True),
    Field("run_id", DataType.string(), nullable=False),
    Field("changes", DataType.int32(), nullable=False),
]

# (type, at, value, run_id, changes)
KeyedRow = tuple[str, datetime, float | None, str, int]


def keyed_table(rows: list[KeyedRow], fields: list[Field] | None = None) -> Table:
    fields = fields or KEYED_FIELDS
    columns = [
        Array([row[0] for row in rows], DataType.string()),
        Array([micros(row[1]) for row in rows], DataType.int64()).cast(UTC_MICROS),
        Array([row[2] for row in rows], DataType.float64()),
        Array([row[3] for row in rows], DataType.string()),
        Array([row[4] for row in rows], DataType.int32()),
    ]
    return Table.from_arrays(
        [column.cast(field.type) for column, field in zip(columns, fields, strict=True)],
        schema=ArrowSchema(fields),
    )
