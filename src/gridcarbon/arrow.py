"""Arrow column and table builders shared by every writer (specs/003, D-14).

Moved from `sources/eia/writers.py` and `ops.py`, which held equivalent copies; `string_field`
replaces the `_string` copies of `ops.py`, `quarantine.py` and the source writers. Columns are
built from integers, as `arro3` cannot convert `datetime` or `date` (`delta_io` module
docstring, D-34).
"""

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Final

from arro3.core import Array, DataType, Table
from deltalake import Field as DeltaField
from deltalake import Schema
from deltalake.schema import PrimitiveType

_EPOCH: Final = datetime(1970, 1, 1, tzinfo=UTC)
_MICROSECOND: Final = timedelta(microseconds=1)
_UTC_MICROS: Final = DataType.timestamp("us", tz="UTC")


def _micros(instant: datetime) -> int:
    return (instant - _EPOCH) // _MICROSECOND


def timestamps(values: Sequence[datetime | None]) -> Array:
    return Array(
        [None if value is None else _micros(value) for value in values], DataType.int64()
    ).cast(_UTC_MICROS)


def strings(values: Sequence[str | None]) -> Array:
    return Array(list(values), DataType.string())


def longs(values: Sequence[int]) -> Array:
    return Array(list(values), DataType.int64())


def string_field(name: str, *, nullable: bool = False) -> DeltaField:
    """A Delta string column; not nullable unless asked."""
    return DeltaField(name, PrimitiveType("string"), nullable=nullable)


def table_from(schema: Schema, columns: list[Array]) -> Table:
    """Arrow table in the order, types and nullability of the Delta `schema`."""
    arrow = schema.to_arrow()
    fields = [arrow.field(index) for index in range(len(arrow))]
    return Table.from_arrays(
        [column.cast(field.type) for column, field in zip(columns, fields, strict=True)],
        schema=arrow,
    )


def aware_utc(name: str, instant: datetime) -> datetime:
    if instant.tzinfo is None or instant.utcoffset() != timedelta(0):
        raise ValueError(f"{name} must be a timezone-aware UTC datetime")
    return instant
