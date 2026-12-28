"""Delta table I/O through delta-rs, the only Delta writer (ADR-0009; specs/002 design.md).

This module creates a table if it is missing, appends to it, runs `MERGE` (upsert or
insert-only, optionally deleting rows the source lacks), replaces a small table whose content
changed, retries on a commit conflict and reads a table back.

Data is passed as `arro3.core` objects through the Arrow PyCapsule interface; `pyarrow` is
not a dependency (D-34). Table URIs come from `storage.table_uri` and storage options from
`storage.delta_storage_options`; no secret appears in an error message.
"""

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import structlog
from arro3.core import DataType, Field, Table
from arro3.core import Schema as ArrowSchema
from deltalake import DeltaTable, QueryBuilder, Schema, write_deltalake
from deltalake.exceptions import CommitFailedError

from gridcarbon.config import Settings
from gridcarbon.storage import (
    MIN_READER_VERSION,
    MIN_WRITER_VERSION,
    create_table,
    delta_storage_options,
)
from gridcarbon.windows import TimeWindow

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_log = structlog.get_logger(__name__)


class DeltaIOError(ValueError):
    """A Delta read or write was refused before anything was written."""


class TableMismatchError(DeltaIOError):
    """An existing table differs from the expected protocol, schema or partitioning."""


class SourceSchemaError(DeltaIOError):
    """The data to write does not have exactly the table's Arrow schema."""


class MergeKeyError(DeltaIOError):
    """The keys of a `MERGE` cannot identify rows: unusable columns or repeated values."""


@dataclass(frozen=True)
class Update:
    """What a `MERGE` does to a matched row.

    `assignments` maps a target column to a SQL expression over `target` and `source`.
    `when` is required: without it delta-rs rewrites every matched row, changed or not
    (spike 001, SQ-5). It covers business columns only, never run metadata; build it with
    `any_distinct` to compare for change.
    """

    assignments: Mapping[str, str]
    when: str


@dataclass(frozen=True)
class Delete:
    """Delete target rows that the source of a `MERGE` lacks (specs/005, D-22).

    With `window`, only rows whose timestamp `column` is in `[start, end)` may be deleted, and
    rows outside it are untouched. Without it, every unmatched target row is deleted.
    """

    column: str
    window: TimeWindow | None = None


@dataclass(frozen=True)
class MergeCounts:
    """Row counts of a write: the delta-rs `MERGE` metrics, or a key comparison."""

    source_rows: int
    inserted: int
    updated: int
    deleted: int = 0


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

    return _checked(DeltaTable(uri, storage_options=options), uri, schema, partition_by)


def check_if_present(uri: str, schema: Schema, settings: Settings) -> None:
    """Raise `TableMismatchError` if there is a table at `uri` that `create_if_missing` rejects.

    Writes nothing: for a caller that must check several tables before it creates any.
    """
    options = delta_storage_options(uri, settings).get_secret_value()
    if DeltaTable.is_deltatable(uri, storage_options=options):
        _checked(DeltaTable(uri, storage_options=options), uri, schema, None)


def _checked(
    table: DeltaTable, uri: str, schema: Schema, partition_by: Sequence[str] | None
) -> DeltaTable:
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
    _check_source_schema(table, data)
    # A `DeltaTable` handle carries its own storage options to the write.
    write_deltalake(table, data, mode="append")


def merge(
    table: DeltaTable,
    data: Table,
    keys: Sequence[str],
    update: Update | None = None,
    delete: Delete | None = None,
) -> MergeCounts:
    """Merge `data` into `table` on `keys`; unmatched source rows are inserted.

    Without `update` the merge is insert-only and matched rows stay as they are. With `delete`,
    target rows that `data` lacks are deleted in the same commit. The match is on the version
    `table` has loaded. A merge that changes nothing adds no commit; so does one with empty
    `data` and no `delete`.

    Nothing is written, and an error is raised, if `data` does not have the table's exact
    schema (`SourceSchemaError`) or if `keys` cannot identify rows (`MergeKeyError`): no
    keys, a column that is missing or nullable in the table (NULL never equals NULL, so
    such a row would be inserted again on every run), or two source rows with one key
    (delta-rs inserts both when the key is new). `CommitFailedError` is not caught here:
    see `retry_on_conflict`.
    """
    _check_source_schema(table, data)
    _check_merge_keys(table, data, keys)
    merger = table.merge(
        data,
        " AND ".join(f"target.`{key}` = source.`{key}`" for key in keys),
        source_alias="source",
        target_alias="target",
    )
    if update is not None:
        assignments = {f"`{column}`": value for column, value in update.assignments.items()}
        merger = merger.when_matched_update(assignments, predicate=update.when)
    merger = merger.when_not_matched_insert_all()
    if delete is not None:
        merger = merger.when_not_matched_by_source_delete(_delete_predicate(delete))
    metrics = merger.execute()
    return MergeCounts(
        source_rows=metrics["num_source_rows"],
        inserted=metrics["num_target_rows_inserted"],
        updated=metrics["num_target_rows_updated"],
        deleted=metrics["num_target_rows_deleted"],
    )


def replace_if_changed(table: DeltaTable, data: Table, keys: Sequence[str]) -> MergeCounts:
    """Overwrite `table` with `data`, in one commit, only if their rows differ (ADR-0009).

    For small dimension tables: both are held in memory and compared row by row, by `keys`.
    Equal content, in any order, adds no commit. The schema rule is that of `append`, the key
    rule that of `merge`. A timestamp column is refused (`DeltaIOError`): no dimension has one.
    """
    _check_source_schema(table, data)
    _check_merge_keys(table, data, keys)
    if any(DataType.is_timestamp(field.type) for field in _fields(data.schema)):
        raise DeltaIOError("replace_if_changed does not compare timestamp columns")
    names = [field.name for field in _fields(data.schema)]
    columns = [data.column(name).to_pylist() for name in names]
    new = {
        tuple(row[key] for key in keys): row
        for row in (dict(zip(names, values, strict=True)) for values in zip(*columns, strict=True))
    }
    old = {tuple(row[key] for key in keys): row for row in read_rows(table)}
    counts = MergeCounts(
        source_rows=data.num_rows,
        inserted=len(new.keys() - old.keys()),
        updated=sum(new[key] != old[key] for key in new.keys() & old.keys()),
        deleted=len(old.keys() - new.keys()),
    )
    if counts.inserted or counts.updated or counts.deleted:
        write_deltalake(table, data, mode="overwrite")
    return counts


def _delete_predicate(delete: Delete) -> str | None:
    if delete.window is None:
        return None
    # As integers, so that no timestamp literal has to be parsed by DataFusion.
    start, end = (
        f"arrow_cast({(instant - _EPOCH) // timedelta(microseconds=1)}, "
        "'Timestamp(Microsecond, Some(\"UTC\"))')"
        for instant in (delete.window.start, delete.window.end)
    )
    return f"target.`{delete.column}` >= {start} AND target.`{delete.column}` < {end}"


def any_distinct(*columns: str) -> str:
    """NULL-safe predicate: true if any of `columns` differs between target and source."""
    if not columns:
        raise ValueError("a change predicate needs at least one column")
    # delta-rs 1.7.0 misparses unparenthesised `IS DISTINCT FROM` joined by OR (SQ-4).
    return " OR ".join(
        f"(target.`{column}` IS DISTINCT FROM source.`{column}`)" for column in columns
    )


def retry_on_conflict[T](fn: Callable[[], T], *, attempts: int) -> T:
    """Call `fn` until it does not raise `CommitFailedError`, at most `attempts` times.

    `fn` must open its own table handle and redo the whole `MERGE`, including anything it
    read to build the source: a handle that lost a conflict is still at the old version.
    No delay between attempts. The last `CommitFailedError` propagates; other errors are
    never retried.
    """
    if attempts < 1:
        raise ValueError(f"attempts must be at least 1, got {attempts}")
    for attempt in range(1, attempts):
        try:
            return fn()
        except CommitFailedError:
            _log.warning("delta commit conflict, retrying", attempt=attempt, attempts=attempts)
    return fn()


def read_rows(table: DeltaTable) -> list[dict[str, object]]:
    """Every row of the version `table` has loaded, in no particular order.

    Meant for the small ops tables (design.md, "Reads"): the whole table is held in
    memory. Timestamps come back as UTC `datetime`.
    """
    schema = table.schema().to_arrow()
    timestamps = {field.name for field in _fields(schema) if DataType.is_timestamp(field.type)}
    # Timestamps are read as integers: arro3's own conversion needs `tzdata` on Windows.
    columns = ", ".join(
        f'arrow_cast("{name}", \'Int64\') AS "{name}"' if name in timestamps else f'"{name}"'
        for name in schema.names
    )
    query = f"SELECT {columns} FROM t"  # noqa: S608 - only column names of the table's schema
    result = QueryBuilder().register("t", table).execute(query).read_all()
    values: list[list[object]] = []
    for name in schema.names:
        column = result.column(name).to_pylist()
        if name in timestamps:
            column = [
                None if micros is None else _EPOCH + timedelta(microseconds=micros)
                for micros in column
            ]
        values.append(column)
    return [dict(zip(schema.names, row, strict=True)) for row in zip(*values, strict=True)]


def _check_source_schema(table: DeltaTable, data: Table) -> None:
    differences = _schema_differences(table.schema().to_arrow(), data.schema)
    if differences:
        raise SourceSchemaError(
            f"data does not match the schema of {table.table_uri}: {'; '.join(differences)}"
        )


def _check_merge_keys(table: DeltaTable, data: Table, keys: Sequence[str]) -> None:
    schema = table.schema().to_arrow()
    if not keys:
        raise MergeKeyError("a MERGE needs at least one key column")
    unknown = [key for key in keys if key not in schema.names]
    if unknown:
        raise MergeKeyError(f"key columns not in {table.table_uri}: {', '.join(unknown)}")
    nullable = [key for key in keys if schema.field(key).nullable]
    if nullable:
        raise MergeKeyError(f"key columns nullable in {table.table_uri}: {', '.join(nullable)}")

    columns: list[list[object]] = []
    for key in keys:
        column = data.column(key)
        if DataType.is_timestamp(column.type):
            column = column.cast(DataType.int64())  # no `datetime` conversion, as in reads
        columns.append(column.to_pylist())
    repeated = data.num_rows - len(set(zip(*columns, strict=True)))
    if repeated:
        # Counts only: the values are data and stay out of logs.
        raise MergeKeyError(
            f"source for {table.table_uri} repeats the key ({', '.join(keys)}) in {repeated} row(s)"
        )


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
