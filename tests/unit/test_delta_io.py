"""`delta_io` create-if-missing and append on local tables (specs/002 T3a; FR-5, AC-5 partial)."""

from pathlib import Path

import pytest
from arro3.core import DataType, Field
from delta_io_support import (
    FIELDS,
    PARTITION_BY,
    ROWS,
    ROWS_WITHOUT_NULLS,
    SCHEMA,
    UTC_MICROS,
    arrow_table,
    read_rows,
)
from deltalake import DeltaTable, Schema, write_deltalake
from deltalake import Field as DeltaField
from deltalake.exceptions import DeltaError
from deltalake.schema import PrimitiveType

from gridcarbon.config import Settings, load_settings
from gridcarbon.delta_io import (
    SourceSchemaError,
    TableMismatchError,
    append,
    create_if_missing,
)
from gridcarbon.storage import (
    MIN_READER_VERSION,
    MIN_WRITER_VERSION,
    Layer,
    Source,
    create_table,
    table_uri,
)


@pytest.fixture
def settings(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Settings:
    monkeypatch.setenv("GRIDCARBON_STORAGE_URI", str(tmp_path / "lake"))
    return load_settings()


@pytest.fixture
def uri(settings: Settings) -> str:
    return table_uri(settings.require_storage_uri(), Layer.BRONZE, Source.EIA, "region_data_pages")


def log_files(uri: str) -> list[str]:
    log = Path(DeltaTable(uri).table_uri.removeprefix("file://")) / "_delta_log"
    return sorted(path.name for path in log.glob("*.json"))


def with_field(position: int, field: Field) -> list[Field]:
    return [field if index == position else f for index, f in enumerate(FIELDS)]


# --- create_if_missing ----------------------------------------------------------------------


def test_create_if_missing_creates_the_table_with_pinned_protocol_schema_and_partitions(
    uri: str, settings: Settings
) -> None:
    table = create_if_missing(uri, SCHEMA, settings, PARTITION_BY)

    protocol = table.protocol()
    assert (protocol.min_reader_version, protocol.min_writer_version) == (
        MIN_READER_VERSION,
        MIN_WRITER_VERSION,
    )
    assert protocol.reader_features is None
    assert protocol.writer_features is None
    assert table.schema() == SCHEMA
    assert table.metadata().partition_columns == PARTITION_BY
    assert table.version() == 0


def test_create_if_missing_twice_adds_no_commit(uri: str, settings: Settings) -> None:
    create_if_missing(uri, SCHEMA, settings, PARTITION_BY)
    before = log_files(uri)

    again = create_if_missing(uri, SCHEMA, settings, PARTITION_BY)

    assert again.version() == 0
    assert log_files(uri) == before
    assert again.schema() == SCHEMA


def test_create_if_missing_on_a_table_with_rows_leaves_it_unchanged(
    uri: str, settings: Settings
) -> None:
    append(create_if_missing(uri, SCHEMA, settings, PARTITION_BY), arrow_table(ROWS))
    before = log_files(uri)

    again = create_if_missing(uri, SCHEMA, settings, PARTITION_BY)

    assert again.version() == 1
    assert log_files(uri) == before
    assert read_rows(again) == ROWS


def test_create_if_missing_without_partitions_creates_an_unpartitioned_table(
    uri: str, settings: Settings
) -> None:
    table = create_if_missing(uri, SCHEMA, settings)

    assert table.metadata().partition_columns == []
    assert create_if_missing(uri, SCHEMA, settings).version() == 0


@pytest.mark.parametrize(
    "expected",
    [
        pytest.param(
            Schema([*SCHEMA.fields, DeltaField("extra", PrimitiveType("string"), nullable=True)]),
            id="extra-column",
        ),
        pytest.param(
            Schema(
                [
                    *SCHEMA.fields[:1],
                    DeltaField("page_offset", PrimitiveType("integer"), nullable=False),
                    *SCHEMA.fields[2:],
                ]
            ),
            id="column-type",
        ),
        pytest.param(
            Schema(
                [
                    *SCHEMA.fields[:2],
                    DeltaField("value", PrimitiveType("double"), nullable=False),
                    *SCHEMA.fields[3:],
                ]
            ),
            id="nullability",
        ),
        pytest.param(
            Schema([SCHEMA.fields[1], SCHEMA.fields[0], *SCHEMA.fields[2:]]), id="column-order"
        ),
    ],
)
def test_existing_table_with_another_schema_is_rejected_and_left_unchanged(
    uri: str, settings: Settings, expected: Schema
) -> None:
    create_if_missing(uri, SCHEMA, settings, PARTITION_BY)
    before = log_files(uri)

    with pytest.raises(TableMismatchError, match="does not match"):
        create_if_missing(uri, expected, settings, PARTITION_BY)

    assert log_files(uri) == before
    assert DeltaTable(uri).schema() == SCHEMA


@pytest.mark.parametrize(
    ("existing", "expected"),
    [
        pytest.param(PARTITION_BY, None, id="partitioned-expected-none"),
        pytest.param(None, PARTITION_BY, id="none-expected-partitioned"),
        pytest.param(["ingestion_date"], ["run_id"], id="another-column"),
        pytest.param(["run_id", "ingestion_date"], ["ingestion_date", "run_id"], id="order"),
    ],
)
def test_existing_table_with_other_partition_columns_is_rejected(
    uri: str, settings: Settings, existing: list[str] | None, expected: list[str] | None
) -> None:
    create_table(uri, SCHEMA, settings, existing)

    with pytest.raises(TableMismatchError, match="partition columns"):
        create_if_missing(uri, SCHEMA, settings, expected)


@pytest.mark.parametrize(
    "configuration",
    [
        pytest.param({"delta.minReaderVersion": "1", "delta.minWriterVersion": "3"}, id="1-3"),
        pytest.param({"delta.enableChangeDataFeed": "true"}, id="change-data-feed-1-4"),
        pytest.param(
            {"delta.minReaderVersion": "3", "delta.minWriterVersion": "7"}, id="3-7-features"
        ),
    ],
)
def test_existing_table_with_another_protocol_is_rejected(
    uri: str, settings: Settings, configuration: dict[str, str]
) -> None:
    # Created behind `create_table`'s back, as another tool or an older version could have.
    DeltaTable.create(uri, SCHEMA, partition_by=PARTITION_BY, configuration=configuration)

    with pytest.raises(TableMismatchError, match="protocol"):
        create_if_missing(uri, SCHEMA, settings, PARTITION_BY)


def test_mismatch_error_lists_every_problem(uri: str, settings: Settings) -> None:
    DeltaTable.create(
        uri, SCHEMA, configuration={"delta.minReaderVersion": "1", "delta.minWriterVersion": "3"}
    )
    expected = Schema([*SCHEMA.fields, DeltaField("extra", PrimitiveType("long"), nullable=True)])

    with pytest.raises(TableMismatchError) as excinfo:
        create_if_missing(uri, expected, settings, PARTITION_BY)

    message = str(excinfo.value)
    assert "protocol 1/3" in message
    assert "partition columns [], expected ['ingestion_date']" in message
    assert "missing columns extra" in message


# --- create_table partition_by --------------------------------------------------------------


@pytest.mark.parametrize(
    ("partition_by", "match"),
    [
        pytest.param(["nope"], "not in the schema: nope", id="unknown"),
        pytest.param(["ingestion_date", "ingestion_date"], "repeated", id="repeated"),
    ],
)
def test_create_table_rejects_bad_partition_columns_and_writes_nothing(
    uri: str, settings: Settings, partition_by: list[str], match: str
) -> None:
    with pytest.raises(ValueError, match=match):
        create_table(uri, SCHEMA, settings, partition_by)

    assert not DeltaTable.is_deltatable(uri)


def test_delta_rs_alone_commits_a_broken_table_for_an_unknown_partition_column(
    tmp_path: Path,
) -> None:
    # Why `create_table` checks partition columns itself (delta-rs 1.7.0). If this starts
    # failing, delta-rs fixed it; the check in `create_table` can stay.
    uri = (tmp_path / "broken").as_uri()

    with pytest.raises(DeltaError, match="not found in schema"):
        DeltaTable.create(uri, SCHEMA, partition_by=["nope"])

    assert DeltaTable.is_deltatable(uri)


# --- append ---------------------------------------------------------------------------------


def test_append_writes_all_rows_in_one_commit_under_the_partition(
    uri: str, settings: Settings
) -> None:
    table = create_if_missing(uri, SCHEMA, settings, PARTITION_BY)

    append(table, arrow_table(ROWS))

    reopened = DeltaTable(uri)
    assert reopened.version() == 1
    assert read_rows(reopened) == ROWS
    days = sorted({file_uri.split("/")[-2] for file_uri in reopened.file_uris()})
    assert days == ["ingestion_date=2026-12-01", "ingestion_date=2026-12-02"]
    assert reopened.protocol().min_writer_version == MIN_WRITER_VERSION
    assert reopened.protocol().writer_features is None


def test_append_twice_keeps_both_copies(uri: str, settings: Settings) -> None:
    # Bronze appends on every run, reruns included (design.md, "Idempotency").
    table = create_if_missing(uri, SCHEMA, settings, PARTITION_BY)

    append(table, arrow_table(ROWS))
    append(table, arrow_table(ROWS))

    reopened = DeltaTable(uri)
    assert reopened.version() == 2
    assert read_rows(reopened) == sorted(ROWS * 2, key=lambda row: row[1])


MISMATCHES = [
    pytest.param(
        with_field(1, Field("page_offset", DataType.int32(), nullable=False)),
        "column page_offset has type Int32, expected Int64",
        id="narrower-integer",
    ),
    pytest.param(
        with_field(3, Field("ingested_at", DataType.timestamp("ms", tz="UTC"), nullable=False)),
        "column ingested_at has type",
        id="millisecond-timestamp",
    ),
    pytest.param(
        with_field(3, Field("ingested_at", DataType.timestamp("us", tz="+00:00"), nullable=False)),
        "column ingested_at has type",
        id="time-zone-label",
    ),
    pytest.param(
        with_field(3, Field("ingested_at", DataType.timestamp("us"), nullable=False)),
        "column ingested_at has type",
        id="naive-timestamp",
    ),
    pytest.param(
        with_field(0, Field("run_id", DataType.string(), nullable=True)),
        "column run_id is nullable, expected not nullable",
        id="nullable-into-not-null",
    ),
    pytest.param(
        with_field(2, Field("value", DataType.float64(), nullable=False)),
        "column value is not nullable, expected nullable",
        id="not-null-into-nullable",
    ),
    pytest.param(
        with_field(0, Field("run_id", DataType.string(), nullable=False, metadata={"k": "v"})),
        "column run_id has different field metadata",
        id="field-metadata",
    ),
]


@pytest.mark.parametrize(("fields", "match"), MISMATCHES)
def test_append_rejects_a_source_schema_that_delta_rs_would_cast_and_writes_nothing(
    uri: str, settings: Settings, fields: list[Field], match: str
) -> None:
    table = create_if_missing(uri, SCHEMA, settings, PARTITION_BY)
    source = arrow_table(ROWS_WITHOUT_NULLS, fields)

    with pytest.raises(SourceSchemaError, match=match):
        append(table, source)

    assert DeltaTable(uri).version() == 0


def test_append_rejects_reordered_columns(uri: str, settings: Settings) -> None:
    table = create_if_missing(uri, SCHEMA, settings, PARTITION_BY)
    source = arrow_table(ROWS)
    reordered = source.select(["page_offset", "run_id", "value", "ingested_at", "ingestion_date"])

    with pytest.raises(SourceSchemaError, match="column order page_offset, run_id"):
        append(table, reordered)

    assert DeltaTable(uri).version() == 0


@pytest.mark.parametrize(
    ("columns", "match"),
    [
        pytest.param(["run_id", "page_offset", "value", "ingested_at"], "missing", id="missing"),
        pytest.param(
            ["run_id", "page_offset", "value", "ingested_at", "ingestion_date", "run_id"],
            "repeated columns run_id",
            id="repeated",
        ),
    ],
)
def test_append_rejects_missing_or_repeated_columns(
    uri: str, settings: Settings, columns: list[str], match: str
) -> None:
    table = create_if_missing(uri, SCHEMA, settings, PARTITION_BY)
    source = arrow_table(ROWS).select(columns)

    with pytest.raises(SourceSchemaError, match=match):
        append(table, source)

    assert DeltaTable(uri).version() == 0


def test_append_rejects_an_extra_column(uri: str, settings: Settings) -> None:
    table = create_if_missing(uri, SCHEMA, settings, PARTITION_BY)
    source = arrow_table(ROWS)
    extra = source.append_column(
        Field("extra", DataType.string(), nullable=True), source.column("run_id")
    )

    with pytest.raises(SourceSchemaError, match="unexpected columns extra"):
        append(table, extra)

    assert DeltaTable(uri).version() == 0


def test_delta_rs_alone_casts_a_mismatched_source_silently(uri: str, settings: Settings) -> None:
    # Why `append` compares schemas (spike 001, SQ-4): delta-rs 1.7.0 accepts an Int32
    # source for an Int64 column and a nullable one for a NOT NULL column without an error.
    create_if_missing(uri, SCHEMA, settings, PARTITION_BY)
    fields = with_field(1, Field("page_offset", DataType.int32(), nullable=True))

    write_deltalake(uri, arrow_table(ROWS, fields), mode="append")

    assert read_rows(DeltaTable(uri)) == ROWS


def test_utc_micros_is_the_arrow_type_of_a_delta_timestamp() -> None:
    assert SCHEMA.to_arrow().field("ingested_at").type == UTC_MICROS
