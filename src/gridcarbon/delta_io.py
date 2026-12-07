"""Delta table I/O through delta-rs, the only Delta writer (ADR-0009; specs/002 design.md).

This module covers creating a table if it is missing and appending to it. `MERGE`, the
commit-conflict retry and reads come later (specs/002 T3b).

Data is passed as `arro3.core` objects through the Arrow PyCapsule interface; `pyarrow` is
not a dependency (D-34). Table URIs come from `storage.table_uri` and storage options from
`storage.delta_storage_options`; no secret appears in an error message.
"""

from collections.abc import Sequence

from arro3.core import DataType, Field, Table
from arro3.core import Schema as ArrowSchema
from deltalake import DeltaTable, Schema, write_deltalake

from gridcarbon.config import Settings
from gridcarbon.storage import (
    MIN_READER_VERSION,
    MIN_WRITER_VERSION,
    create_table,
    delta_storage_options,
)


class DeltaIOError(ValueError):
    """A Delta read or write was refused before anything was written."""


class TableMismatchError(DeltaIOError):
    """An existing table differs from the expected protocol, schema or partitioning."""


class SourceSchemaError(DeltaIOError):
    """The data to write does not have exactly the table's Arrow schema."""


def create_if_missing(
    uri: str, schema: Schema, settings: Settings, partition_by: Sequence[str] | None = None
) -> DeltaTable:
    """Open the table at `uri`, creating it first if there is none.

    A new table is created by `storage.create_table`, with the pinned protocol. An existing
    one must have exactly that protocol (reader 1, writer 2, no features), `schema` and the
    partition columns `partition_by` in that order; otherwise `TableMismatchError` is
    raised and nothing is written. Calling it again on the same table adds no commit.
    """
    options = delta_storage_options(uri, settings).get_secret_value()
    if not DeltaTable.is_deltatable(uri, storage_options=options):
        return create_table(uri, schema, settings, partition_by)

    table = DeltaTable(uri, storage_options=options)
    problems = _table_problems(table, schema, list(partition_by or ()))
    if problems:
        raise TableMismatchError(f"existing table {uri} does not match: {'; '.join(problems)}")
    return table


def append(table: DeltaTable, data: Table) -> None:
    """Append `data` to `table` in one commit, after checking its schema.

    delta-rs casts a source of another type, precision, time zone label, nullability or
    column order to the table's schema without an error (spike 001, SQ-4; and probes in
    specs/002 T3a). So the Arrow schema of `data` must equal the table's exactly, or
    `SourceSchemaError` is raised and nothing is written. Not idempotent by design:
    bronze appends on every run (design.md, "Idempotency").
    """
    differences = _schema_differences(table.schema().to_arrow(), data.schema)
    if differences:
        raise SourceSchemaError(
            f"data does not match the schema of {table.table_uri}: {'; '.join(differences)}"
        )
    # A `DeltaTable` handle carries its own storage options to the write.
    write_deltalake(table, data, mode="append")


def _table_problems(table: DeltaTable, schema: Schema, partition_by: list[str]) -> list[str]:
    problems: list[str] = []
    protocol = table.protocol()
    versions = (protocol.min_reader_version, protocol.min_writer_version)
    features = sorted({*(protocol.reader_features or []), *(protocol.writer_features or [])})
    if versions != (MIN_READER_VERSION, MIN_WRITER_VERSION) or features:
        problems.append(
            f"protocol {versions[0]}/{versions[1]} with features {', '.join(features) or 'none'}"
            f", expected {MIN_READER_VERSION}/{MIN_WRITER_VERSION} without features"
        )
    partition_columns = list(table.metadata().partition_columns)
    if partition_columns != partition_by:
        problems.append(f"partition columns {partition_columns}, expected {partition_by}")
    problems += _schema_differences(schema.to_arrow(), table.schema().to_arrow())
    return problems


def _schema_differences(expected: ArrowSchema, actual: ArrowSchema) -> list[str]:
    """Human-readable differences between two Arrow schemas; empty when they are equal."""
    expected_fields = {field.name: field for field in _fields(expected)}
    actual_fields = {field.name: field for field in _fields(actual)}
    differences: list[str] = []
    if len(actual_fields) != len(actual):
        names = [field.name for field in _fields(actual)]
        repeated = sorted({name for name in names if names.count(name) > 1})
        differences.append(f"repeated columns {', '.join(repeated)}")

    missing = [name for name in expected_fields if name not in actual_fields]
    extra = [name for name in actual_fields if name not in expected_fields]
    if missing:
        differences.append(f"missing columns {', '.join(missing)}")
    if extra:
        differences.append(f"unexpected columns {', '.join(extra)}")

    for name, want in expected_fields.items():
        got = actual_fields.get(name)
        if got is None:
            continue
        if want.type != got.type:
            differences.append(
                f"column {name} has type {_type_name(got.type)}, expected {_type_name(want.type)}"
            )
        if want.nullable != got.nullable:
            differences.append(
                f"column {name} is {_nullability(got.nullable)}, "
                f"expected {_nullability(want.nullable)}"
            )
        if want.metadata != got.metadata:
            differences.append(f"column {name} has different field metadata")

    if not missing and not extra and list(expected_fields) != list(actual_fields):
        differences.append(
            f"column order {', '.join(actual_fields)}, expected {', '.join(expected_fields)}"
        )
    if not differences and expected != actual:
        differences.append("schema metadata differs")
    return differences


def _fields(schema: ArrowSchema) -> list[Field]:
    # The arro3 stubs declare indexing, not iteration.
    return [schema.field(index) for index in range(len(schema))]


def _type_name(data_type: DataType) -> str:
    return str(data_type).strip().removeprefix("arro3.core.DataType<").removesuffix(">")


def _nullability(nullable: bool) -> str:
    return "nullable" if nullable else "not nullable"
