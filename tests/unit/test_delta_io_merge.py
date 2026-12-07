"""`delta_io` MERGE, conflict retry and reads on local tables (specs/002 T3b).

FR-8, AC-5 and AC-21, all partial: the silver and watermark rules come in T8 and T9a.
"""

from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest
from arro3.core import Array, DataType, Field, Table
from arro3.core import Schema as ArrowSchema
from delta_io_support import (
    AT,
    KEYED_FIELDS,
    KEYED_SCHEMA,
    KEYS,
    PARTITION_BY,
    ROWS,
    SCHEMA,
    KeyedRow,
    arrow_table,
    keyed_table,
)
from deltalake import DeltaTable, Schema, write_deltalake
from deltalake import Field as DeltaField
from deltalake.exceptions import CommitFailedError, DeltaError
from deltalake.schema import PrimitiveType

from gridcarbon.config import Settings, load_settings
from gridcarbon.delta_io import (
    MergeCounts,
    MergeKeyError,
    SourceSchemaError,
    Update,
    any_distinct,
    append,
    create_if_missing,
    merge,
    read_rows,
    retry_on_conflict,
)
from gridcarbon.sources.eia.config import OPS_COMMIT_ATTEMPTS
from gridcarbon.storage import MIN_WRITER_VERSION, Layer, Source, table_uri

LATER = AT + timedelta(hours=1)
FIRST: list[KeyedRow] = [("D", AT, 1.5, "run-1", 0), ("NG", AT, None, "run-1", 0)]
# The same data from a later run: only the run metadata differs.
RERUN: list[KeyedRow] = [(kind, at, value, "run-2", 0) for kind, at, value, _, _ in FIRST]
UPDATE = Update(
    {"value": "source.value", "run_id": "source.run_id", "changes": "target.changes + 1"},
    when=any_distinct("value"),
)
_RAW_MATCH = "target.type = source.type AND target.at = source.at"


@pytest.fixture
def settings(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Settings:
    monkeypatch.setenv("GRIDCARBON_STORAGE_URI", str(tmp_path / "lake"))
    return load_settings()


@pytest.fixture
def uri(settings: Settings) -> str:
    uri = table_uri(settings.require_storage_uri(), Layer.SILVER, Source.EIA, "region_hourly")
    create_if_missing(uri, KEYED_SCHEMA, settings)
    return uri


def contents(uri: str) -> list[KeyedRow]:
    rows = read_rows(DeltaTable(uri))
    return sorted(
        (
            (row["type"], row["at"], row["value"], row["run_id"], row["changes"])  # type: ignore[misc]
            for row in rows
        ),
        key=lambda row: (row[0], row[1]),
    )


def upsert(uri: str, rows: list[KeyedRow]) -> MergeCounts:
    return merge(DeltaTable(uri), keyed_table(rows), KEYS, UPDATE)


def insert_only(uri: str, rows: list[KeyedRow]) -> MergeCounts:
    return merge(DeltaTable(uri), keyed_table(rows), KEYS)


def state(uri: str) -> tuple[int, list[str], list[KeyedRow]]:
    table = DeltaTable(uri)
    return table.version(), sorted(table.file_uris()), contents(uri)


# --- upsert ---------------------------------------------------------------------------------


def test_merge_inserts_new_keys_and_keeps_the_protocol(uri: str) -> None:
    assert upsert(uri, FIRST) == MergeCounts(source_rows=2, inserted=2, updated=0)

    assert contents(uri) == FIRST
    protocol = DeltaTable(uri).protocol()
    assert protocol.min_writer_version == MIN_WRITER_VERSION
    assert protocol.writer_features is None


def test_same_source_twice_updates_nothing_and_adds_no_commit(uri: str) -> None:
    upsert(uri, FIRST)
    before = state(uri)

    counts = upsert(uri, RERUN)

    assert counts == MergeCounts(source_rows=2, inserted=0, updated=0)
    assert state(uri) == before


def test_changed_value_updates_only_that_row_with_expressions(uri: str) -> None:
    upsert(uri, FIRST)

    counts = upsert(uri, [("D", AT, 2.5, "run-2", 0), RERUN[1], ("D", LATER, 3.0, "run-2", 0)])

    assert counts == MergeCounts(source_rows=3, inserted=1, updated=1)
    assert contents(uri) == [
        ("D", AT, 2.5, "run-2", 1),
        ("D", LATER, 3.0, "run-2", 0),
        FIRST[1],
    ]


@pytest.mark.parametrize(
    ("old", "new", "updated"),
    [
        pytest.param(None, 1.0, 1, id="null-to-value"),
        pytest.param(1.0, None, 1, id="value-to-null"),
        pytest.param(None, None, 0, id="null-to-null"),
    ],
)
def test_change_predicate_is_null_safe(
    uri: str, old: float | None, new: float | None, updated: int
) -> None:
    upsert(uri, [("D", AT, old, "run-1", 0)])

    assert upsert(uri, [("D", AT, new, "run-2", 0)]).updated == updated

    assert contents(uri)[0][2] == new


def test_any_distinct_parenthesises_every_comparison(uri: str) -> None:
    predicate = any_distinct("value", "run_id")

    assert predicate == (
        "(target.`value` IS DISTINCT FROM source.`value`) OR "
        "(target.`run_id` IS DISTINCT FROM source.`run_id`)"
    )
    upsert(uri, FIRST)
    both = Update({"run_id": "source.run_id"}, when=predicate)
    assert merge(DeltaTable(uri), keyed_table(RERUN), KEYS, both).updated == 2


def test_any_distinct_needs_a_column() -> None:
    with pytest.raises(ValueError, match="at least one column"):
        any_distinct()


def test_update_condition_other_than_change_ignores_an_older_value(uri: str) -> None:
    upsert(uri, [("D", AT, 5.0, "run-1", 0)])
    forward_only = Update({"value": "source.value"}, when="(source.value > target.value)")

    older = keyed_table([("D", AT, 4.0, "run-2", 0)])

    assert merge(DeltaTable(uri), older, KEYS, forward_only).updated == 0
    assert contents(uri)[0][2] == 5.0


# --- insert-only ----------------------------------------------------------------------------


def test_insert_only_rerun_inserts_nothing_and_adds_no_commit(uri: str) -> None:
    assert insert_only(uri, FIRST).inserted == 2
    before = state(uri)

    # A matched row stays as first seen, whatever the source now says.
    counts = insert_only(uri, [("D", AT, 99.0, "run-2", 7), RERUN[1]])

    assert counts == MergeCounts(source_rows=2, inserted=0, updated=0)
    assert state(uri) == before


# --- empty source and refused sources -------------------------------------------------------


@pytest.mark.parametrize("update", [UPDATE, None], ids=["upsert", "insert-only"])
def test_empty_source_changes_nothing(uri: str, update: Update | None) -> None:
    upsert(uri, FIRST)
    before = state(uri)

    counts = merge(DeltaTable(uri), keyed_table([]), KEYS, update)

    assert counts == MergeCounts(source_rows=0, inserted=0, updated=0)
    assert state(uri) == before


@pytest.mark.parametrize("update", [UPDATE, None], ids=["upsert", "insert-only"])
@pytest.mark.parametrize("existing", [[], FIRST], ids=["new-key", "matched-key"])
def test_duplicate_source_keys_are_refused_and_write_nothing(
    uri: str, update: Update | None, existing: list[KeyedRow]
) -> None:
    upsert(uri, existing)
    before = state(uri)
    duplicates = keyed_table([("D", AT, 1.5, "run-2", 0), ("D", AT, 8.0, "run-2", 0)])

    with pytest.raises(MergeKeyError, match=r"repeats the key \(type, at\) in 1 row"):
        merge(DeltaTable(uri), duplicates, KEYS, update)

    assert state(uri) == before


def _raw_upsert(uri: str, rows: list[KeyedRow]) -> int:
    merger = DeltaTable(uri).merge(
        keyed_table(rows), _RAW_MATCH, source_alias="source", target_alias="target"
    )
    merger = merger.when_matched_update({"value": "source.value"}, predicate=any_distinct("value"))
    return int(merger.when_not_matched_insert_all().execute()["num_target_rows_inserted"])


def test_delta_rs_alone_inserts_both_rows_of_a_new_duplicate_key(uri: str) -> None:
    # Why `merge` checks the source keys (delta-rs 1.7.0).
    assert _raw_upsert(uri, [FIRST[0], FIRST[0]]) == 2

    assert contents(uri) == [FIRST[0], FIRST[0]]


def test_delta_rs_alone_picks_the_changing_row_of_a_matched_duplicate_key(uri: str) -> None:
    # Silent while only one of the duplicates satisfies the update predicate.
    upsert(uri, FIRST[:1])

    _raw_upsert(uri, [FIRST[0], ("D", AT, 8.0, "run-2", 0)])

    assert [row[2] for row in contents(uri)] == [8.0]


def test_delta_rs_alone_fails_when_two_duplicates_would_update_one_row(uri: str) -> None:
    upsert(uri, FIRST[:1])

    with pytest.raises(DeltaError, match="multiple source rows"):
        _raw_upsert(uri, [("D", AT, 7.0, "run-2", 0), ("D", AT, 8.0, "run-2", 0)])


NULLABLE_KEY_SCHEMA = Schema([DeltaField("type", PrimitiveType("string"), nullable=True)])


def _null_key_source() -> Table:
    return Table.from_arrays(
        [Array([None], DataType.string())],
        schema=ArrowSchema([Field("type", DataType.string(), nullable=True)]),
    )


def test_nullable_key_column_is_refused(tmp_path: Path, settings: Settings) -> None:
    table = create_if_missing((tmp_path / "nullable").as_uri(), NULLABLE_KEY_SCHEMA, settings)

    with pytest.raises(MergeKeyError, match="key columns nullable"):
        merge(table, _null_key_source(), ["type"])

    assert table.version() == 0


def test_delta_rs_alone_inserts_a_null_key_again_on_every_run(tmp_path: Path) -> None:
    # Why key columns must be NOT NULL: `=` never matches NULL.
    uri = (tmp_path / "nullable").as_uri()
    DeltaTable.create(uri, NULLABLE_KEY_SCHEMA)

    for _ in range(2):
        DeltaTable(uri).merge(
            _null_key_source(),
            "target.type = source.type",
            source_alias="source",
            target_alias="target",
        ).when_not_matched_insert_all().execute()

    assert read_rows(DeltaTable(uri)) == [{"type": None}, {"type": None}]


def test_null_in_a_not_null_key_cannot_even_be_built() -> None:
    # So the schema check alone keeps NULL keys out of a NOT NULL key column.
    with pytest.raises(Exception, match="declared as non-nullable but contains null"):
        keyed_table([(None, AT, 1.0, "run-1", 0)])  # type: ignore[list-item]


@pytest.mark.parametrize(
    ("keys", "match"),
    [
        pytest.param([], "at least one key", id="none"),
        pytest.param(["nope"], "not in .*: nope", id="unknown"),
        pytest.param(["type", "value"], "nullable .*: value", id="nullable"),
    ],
)
def test_unusable_keys_are_refused(uri: str, keys: list[str], match: str) -> None:
    with pytest.raises(MergeKeyError, match=match):
        merge(DeltaTable(uri), keyed_table(FIRST), keys)

    assert DeltaTable(uri).version() == 0


@pytest.mark.parametrize(
    ("position", "field"),
    [
        pytest.param(1, Field("at", DataType.timestamp("us"), nullable=False), id="naive-ts"),
        pytest.param(4, Field("changes", DataType.int64(), nullable=False), id="wider-int"),
        pytest.param(0, Field("type", DataType.string(), nullable=True), id="nullable-key"),
    ],
)
def test_merge_rejects_a_mismatched_source_schema_and_writes_nothing(
    uri: str, position: int, field: Field
) -> None:
    fields = [*KEYED_FIELDS[:position], field, *KEYED_FIELDS[position + 1 :]]

    with pytest.raises(SourceSchemaError, match=f"column {field.name}"):
        merge(DeltaTable(uri), keyed_table(FIRST, fields), KEYS, UPDATE)

    assert DeltaTable(uri).version() == 0


# --- retry_on_conflict ----------------------------------------------------------------------


class Flaky:
    """Raises `error` for the first `failures` calls."""

    def __init__(self, failures: int, error: Exception) -> None:
        self.failures = failures
        self.error = error
        self.calls = 0

    def __call__(self) -> str:
        self.calls += 1
        if self.calls <= self.failures:
            raise self.error
        return "done"


def test_retry_returns_the_result_after_simulated_conflicts() -> None:
    fn = Flaky(OPS_COMMIT_ATTEMPTS - 1, CommitFailedError("simulated"))

    assert retry_on_conflict(fn, attempts=OPS_COMMIT_ATTEMPTS) == "done"
    assert fn.calls == 5


def test_retry_gives_up_after_the_last_attempt() -> None:
    fn = Flaky(100, CommitFailedError("simulated"))

    with pytest.raises(CommitFailedError, match="simulated"):
        retry_on_conflict(fn, attempts=OPS_COMMIT_ATTEMPTS)

    assert fn.calls == 5


def test_retry_does_not_retry_other_errors() -> None:
    fn = Flaky(1, DeltaError("something else"))

    with pytest.raises(DeltaError):
        retry_on_conflict(fn, attempts=OPS_COMMIT_ATTEMPTS)

    assert fn.calls == 1


def test_retry_needs_at_least_one_attempt() -> None:
    fn = Flaky(0, CommitFailedError("simulated"))

    with pytest.raises(ValueError, match="at least 1"):
        retry_on_conflict(fn, attempts=0)

    assert fn.calls == 0


def test_a_real_conflict_is_resolved_by_reopening_and_rereading(uri: str) -> None:
    upsert(uri, [("D", AT, 1.0, "run-1", 0)])
    seen: list[object] = []

    def add_ten() -> MergeCounts:
        table = DeltaTable(uri)
        (row,) = read_rows(table)
        seen.append(row["value"])
        if len(seen) == 1:  # another writer commits between our read and our MERGE
            upsert(uri, [("D", AT, 2.0, "other", 0)])
        source = keyed_table([("D", AT, float(row["value"]) + 10, "run-2", 0)])  # type: ignore[arg-type]
        return merge(table, source, KEYS, UPDATE)

    assert retry_on_conflict(add_ten, attempts=OPS_COMMIT_ATTEMPTS).updated == 1

    assert seen == [1.0, 2.0]
    assert contents(uri) == [("D", AT, 12.0, "run-2", 2)]


def test_delta_rs_does_not_report_a_conflict_after_a_concurrent_append(uri: str) -> None:
    # A stale MERGE is only refused after another MERGE, not after a blind append: the
    # reread-on-conflict rule holds for tables written by MERGE alone, such as watermarks.
    upsert(uri, FIRST[:1])
    stale = DeltaTable(uri)
    write_deltalake(uri, keyed_table(FIRST[1:]), mode="append")

    assert merge(stale, keyed_table([("D", AT, 9.0, "run-2", 0)]), KEYS, UPDATE).updated == 1


# --- read_rows ------------------------------------------------------------------------------


def test_read_rows_of_an_empty_table(uri: str) -> None:
    assert read_rows(DeltaTable(uri)) == []


def test_read_rows_returns_utc_datetimes_dates_and_nulls(
    tmp_path: Path, settings: Settings
) -> None:
    table = create_if_missing((tmp_path / "pages").as_uri(), SCHEMA, settings, PARTITION_BY)
    append(table, arrow_table(ROWS))

    rows = sorted(read_rows(table), key=lambda row: str(row["page_offset"]))

    assert [tuple(row.values()) for row in rows] == ROWS
    assert list(rows[0]) == ["run_id", "page_offset", "value", "ingested_at", "ingestion_date"]
    at = rows[0]["ingested_at"]
    assert isinstance(at, datetime)
    assert at.tzinfo is UTC  # not a `ZoneInfo`, which arro3's own conversion would give
    assert type(rows[0]["ingestion_date"]) is date


def test_read_rows_handles_a_null_timestamp(tmp_path: Path, settings: Settings) -> None:
    schema = Schema([DeltaField("finished_at", PrimitiveType("timestamp"), nullable=True)])
    table = create_if_missing((tmp_path / "runs").as_uri(), schema, settings)
    arrow_schema = ArrowSchema([Field("finished_at", DataType.timestamp("us", tz="UTC"))])
    nulls = Array([None], DataType.int64()).cast(DataType.timestamp("us", tz="UTC"))
    append(table, Table.from_arrays([nulls], schema=arrow_schema))

    assert read_rows(table) == [{"finished_at": None}]


def test_read_rows_sees_the_version_the_handle_loaded(uri: str) -> None:
    upsert(uri, FIRST[:1])
    handle = DeltaTable(uri)

    upsert(uri, FIRST[1:])

    assert [row["type"] for row in read_rows(handle)] == ["D"]
