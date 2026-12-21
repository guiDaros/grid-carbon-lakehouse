"""Bronze append, quarantine `MERGE` and the D-51 guard (specs/002, T7).

FR-5, FR-7, AC-12 (partial), AC-18 (partial), AC-28 (the pure function; wiring is T10a).
Tables are local, under `tmp_path`; pages come from the recorded fixtures through
`parse_chunk`, or from the same fixtures with one record changed in memory (the files are
never modified).
"""

import json
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pytest
from arro3.core import Array, DataType, Table
from deltalake import DeltaTable
from pydantic import SecretStr

from gridcarbon.bronze import BRONZE_SCHEMA
from gridcarbon.config import Settings, load_settings
from gridcarbon.coverage import Stream
from gridcarbon.delta_io import (
    MergeKeyError,
    SourceSchemaError,
    TableMismatchError,
    append,
    create_if_missing,
    merge,
    read_rows,
)
from gridcarbon.echo import contains_secret
from gridcarbon.quarantine import (
    QUARANTINE_KEYS,
    QUARANTINE_MAX_SHARE,
    QUARANTINE_SCHEMA,
    QuarantineRecord,
    QuarantineShareError,
    check_quarantine_share,
    deduplicate_quarantine,
    merge_quarantine,
    quarantine_table,
)
from gridcarbon.sources.eia.client import Page
from gridcarbon.sources.eia.parser import ParsedChunk, parse_chunk
from gridcarbon.sources.eia.planner import FUEL_TYPE, INTERCHANGE, REGION_FORECAST, REGION_REALISED
from gridcarbon.sources.eia.writers import (
    RunWindows,
    append_bronze,
    bronze_table,
    bronze_uri,
    open_bronze,
    open_quarantine,
    quarantine_uri,
)
from gridcarbon.windows import TimeWindow

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "eia"
CHUNK = TimeWindow(datetime(2025, 1, 15, 18, tzinfo=UTC), datetime(2025, 1, 15, 21, tzinfo=UTC))
EFFECTIVE = TimeWindow(datetime(2025, 1, 12, 18, tzinfo=UTC), datetime(2025, 1, 15, 21, tzinfo=UTC))
REGULAR = RunWindows(requested=None, effective=EFFECTIVE)
BACKFILL = RunWindows(
    requested=TimeWindow(
        datetime(2025, 1, 15, 18, tzinfo=UTC), datetime(2025, 1, 15, 21, tzinfo=UTC)
    ),
    effective=EFFECTIVE,
)
# Late in the UTC day, so that a wrong date conversion (local time, or +1 day) shows.
INGESTED_AT = datetime(2026, 12, 9, 23, 59, 59, 123456, tzinfo=UTC)
LATER = datetime(2026, 12, 10, 0, 0, 1, tzinfo=UTC)
FAKE_KEY = SecretStr("fake-eia-key-0123456789")


@pytest.fixture
def settings(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Settings:
    monkeypatch.setenv("GRIDCARBON_STORAGE_URI", str(tmp_path / "lake"))
    return load_settings()


@pytest.fixture
def root(settings: Settings) -> str:
    return settings.require_storage_uri()


def fixture_pages(prefix: str, count: int) -> list[Page]:
    names = [f"{prefix}_p{n}" for n in range(1, count + 1)]
    return [Page(10 * n, (FIXTURES / f"{name}.json").read_bytes()) for n, name in enumerate(names)]


def with_row_changed(name: str, index: int, **changes: object) -> Page:
    """A fixture body in which row `index` has fields replaced; the file is untouched."""
    body = json.loads((FIXTURES / f"{name}.json").read_bytes())
    body["response"]["data"][index].update(changes)
    return Page(0, json.dumps(body).encode())


def version(uri: str) -> int:
    """Latest commit number of the table at `uri`, read on a new handle."""
    return DeltaTable(uri).version()


# --- D-51 guard ---------------------------------------------------------------------------


def test_the_limit_is_five_percent() -> None:
    assert QUARANTINE_MAX_SHARE == 0.05


@pytest.mark.parametrize(
    ("rows_read", "quarantined"),
    [
        (0, 0),  # nothing read: no share to compute
        (100, 0),
        (20, 1),  # exactly 5%
        (100, 5),
        (60, 3),  # exactly 5%; 0.05 * 60 is 3.0000000000000004 in floating point
        (1000, 50),
        (61, 3),
    ],
)
def test_a_share_at_or_under_five_percent_passes(rows_read: int, quarantined: int) -> None:
    check_quarantine_share("region-data", rows_read, quarantined)


@pytest.mark.parametrize(
    ("rows_read", "quarantined"),
    [(20, 2), (100, 6), (61, 4), (1000, 51), (3, 1), (1, 1)],
)
def test_a_share_above_five_percent_fails(rows_read: int, quarantined: int) -> None:
    with pytest.raises(QuarantineShareError) as error:
        check_quarantine_share("fuel-type-data", rows_read, quarantined)
    assert error.value.route == "fuel-type-data"
    assert (error.value.rows_read, error.value.quarantined) == (rows_read, quarantined)
    assert "fuel-type-data" in str(error.value)
    assert f"{quarantined} of {rows_read}" in str(error.value)


def test_the_error_names_the_route_and_the_share_and_nothing_else() -> None:
    with pytest.raises(QuarantineShareError, match=r"region-data.*2 of 20.*10\.0%.*5%"):
        check_quarantine_share("region-data", 20, 2)


def test_negative_counts_are_refused() -> None:
    with pytest.raises(ValueError, match="negative"):
        check_quarantine_share("region-data", -1, 0)
    with pytest.raises(ValueError, match="negative"):
        check_quarantine_share("region-data", 10, -1)


def test_the_guard_reads_a_parsed_chunk() -> None:
    """Fixture rows: 12 read; one invalid is 8.3%, above the limit."""
    page = with_row_changed("region_data_realised_p1", 0, value=5)
    parsed = parse_chunk("region-data", [page])
    assert (parsed.rows_read, len(parsed.quarantine)) == (12, 1)
    with pytest.raises(QuarantineShareError):
        check_quarantine_share("region-data", parsed.rows_read, len(parsed.quarantine))

    clean = parse_chunk("region-data", fixture_pages("region_data_realised", 1))
    check_quarantine_share("region-data", clean.rows_read, len(clean.quarantine))


# --- bronze -------------------------------------------------------------------------------


PAGED = [
    (FUEL_TYPE, "fuel_type_data_paged", 6),
    (INTERCHANGE, "interchange_data_paged", 4),
]


@pytest.mark.parametrize(("stream", "prefix", "count"), PAGED)
def test_payload_bytes_round_trip_through_bronze(
    root: str, settings: Settings, stream: Stream, prefix: str, count: int
) -> None:
    pages = fixture_pages(prefix, count)
    table = open_bronze(root, stream.route, settings)

    written = append_bronze(table, "run-1", stream, CHUNK, pages, REGULAR, INGESTED_AT, length=10)

    rows = sorted(read_rows(table), key=lambda row: int(str(row["page_offset"])))
    assert written == count == len(rows)
    for page, row in zip(pages, rows, strict=True):
        payload = row["payload"]
        assert isinstance(payload, str)
        assert payload.encode("utf-8") == page.body
        assert row["page_offset"] == page.offset
    assert len({row["payload_hash"] for row in rows}) == count


def test_a_body_with_non_ascii_text_and_crlf_round_trips() -> None:
    body = '{"response":{"total":"0","data":[]},"note":"café 日本"}\r\n'
    page = Page(0, body.encode("utf-8"))
    table = bronze_table("run-1", REGION_REALISED, CHUNK, [page], REGULAR, INGESTED_AT)
    assert table.column("payload").to_pylist() == [body]


def test_the_bronze_row_metadata(root: str, settings: Settings) -> None:
    pages = fixture_pages("region_data_realised", 1)
    table = open_bronze(root, "region-data", settings)
    append_bronze(table, "run-7", REGION_REALISED, CHUNK, pages, BACKFILL, INGESTED_AT)

    (row,) = read_rows(table)

    assert row["source"] == "eia"
    assert row["run_id"] == "run-7"
    assert row["route"] == "region-data"
    assert row["http_status"] == 200
    assert row["requested_start"] == BACKFILL.requested.start  # type: ignore[union-attr]
    assert row["requested_end"] == BACKFILL.requested.end  # type: ignore[union-attr]
    assert row["effective_start"] == EFFECTIVE.start
    assert row["effective_end"] == EFFECTIVE.end
    assert row["ingested_at"] == INGESTED_AT  # microseconds kept, UTC
    assert row["ingestion_date"] == date(2026, 12, 9)  # the UTC date, not the next day


def test_a_regular_run_has_null_requested_bounds(root: str, settings: Settings) -> None:
    table = open_bronze(root, "region-data", settings)
    pages = fixture_pages("region_data_realised", 1)
    append_bronze(table, "run-1", REGION_REALISED, CHUNK, pages, REGULAR, INGESTED_AT)

    (row,) = read_rows(table)

    assert row["requested_start"] is None
    assert row["requested_end"] is None


def test_the_partition_column_is_the_utc_date_and_files_are_partitioned(
    root: str, settings: Settings
) -> None:
    table = open_bronze(root, "region-data", settings)
    pages = fixture_pages("region_data_realised", 1)
    append_bronze(table, "run-1", REGION_REALISED, CHUNK, pages, REGULAR, INGESTED_AT)
    append_bronze(table, "run-2", REGION_REALISED, CHUNK, pages, REGULAR, LATER)

    reopened = DeltaTable(bronze_uri(root, "region-data"))

    assert reopened.metadata().partition_columns == ["ingestion_date"]
    assert sorted(str(row["ingestion_date"]) for row in read_rows(reopened)) == [
        "2026-12-09",
        "2026-12-10",
    ]
    partitions = {
        part for path in reopened.file_uris() for part in path.replace("\\", "/").split("/")
    }
    assert {"ingestion_date=2026-12-09", "ingestion_date=2026-12-10"} <= partitions


@pytest.mark.parametrize(("stream", "prefix", "count"), PAGED)
def test_params_equal_the_recorded_request_without_the_key(
    stream: Stream, prefix: str, count: int
) -> None:
    pages = fixture_pages(prefix, count)

    table = bronze_table("run-1", stream, CHUNK, pages, REGULAR, INGESTED_AT, length=10)

    for n, text in enumerate(table.column("params").to_pylist(), start=1):
        recorded = json.loads((FIXTURES / f"{prefix}_p{n}.params.json").read_bytes())["params"]
        assert json.loads(text) == sorted(recorded)
        assert "api_key" not in text


@pytest.mark.parametrize("stream", [REGION_REALISED, REGION_FORECAST, FUEL_TYPE, INTERCHANGE])
def test_params_hold_the_page_offset_and_never_the_key(stream: Stream) -> None:
    table = bronze_table(
        "run-1", stream, CHUNK, [Page(0, b"{}"), Page(5000, b"{}")], REGULAR, INGESTED_AT
    )
    params = [json.loads(text) for text in table.column("params").to_pylist()]
    assert [dict(pairs)["offset"] for pairs in params] == ["0", "5000"]
    assert all(name != "api_key" for pairs in params for name, _ in pairs)


def test_the_key_is_not_in_what_is_written(root: str, settings: Settings) -> None:
    """AC-10 for bronze: the written payload and params hold the key in no searched form."""
    pages = fixture_pages("fuel_type_data_paged", 6)
    table = open_bronze(root, "fuel-type-data", settings)
    append_bronze(table, "run-1", FUEL_TYPE, CHUNK, pages, REGULAR, INGESTED_AT, length=10)

    written = b"".join(
        str(row[column]).encode("utf-8")
        for row in read_rows(table)
        for column in ("payload", "params")
    )

    assert written  # the search below is not vacuous
    assert not contains_secret(written, FAKE_KEY)
    # Control: the same search does find the key, raw, if it is there.
    assert contains_secret(written + FAKE_KEY.get_secret_value().encode(), FAKE_KEY)


def test_a_rerun_appends_bronze_again(root: str, settings: Settings) -> None:
    """Bronze is not idempotent by design (design.md, "Idempotency")."""
    pages = fixture_pages("region_data_realised", 1)
    table = open_bronze(root, "region-data", settings)

    append_bronze(table, "run-1", REGION_REALISED, CHUNK, pages, REGULAR, INGESTED_AT)
    append_bronze(table, "run-1", REGION_REALISED, CHUNK, pages, REGULAR, INGESTED_AT)

    assert len(read_rows(table)) == 2
    assert version(bronze_uri(root, "region-data")) == 2  # create, then one commit per append


def test_all_pages_of_a_chunk_are_one_commit(root: str, settings: Settings) -> None:
    table = open_bronze(root, "fuel-type-data", settings)
    append_bronze(
        table,
        "run-1",
        FUEL_TYPE,
        CHUNK,
        fixture_pages("fuel_type_data_paged", 6),
        REGULAR,
        INGESTED_AT,
        length=10,
    )
    assert version(bronze_uri(root, "fuel-type-data")) == 1  # create, one append


def test_bronze_refuses_a_table_of_another_type_and_writes_nothing(
    root: str, settings: Settings
) -> None:
    table = open_bronze(root, "region-data", settings)
    good = bronze_table(
        "run-1",
        REGION_REALISED,
        CHUNK,
        fixture_pages("region_data_realised", 1),
        REGULAR,
        INGESTED_AT,
    )
    index = good.column_names.index("page_offset")
    columns = [
        Array([0], DataType.int64()).cast(DataType.int32())
        if i == index
        else good.column(i).chunks[0]
        for i in range(len(good.column_names))
    ]
    wrong = Table.from_arrays(columns, names=good.column_names)

    with pytest.raises(SourceSchemaError, match="page_offset"):
        append(table, wrong)

    assert read_rows(table) == []
    assert version(bronze_uri(root, "region-data")) == 0


def test_an_existing_bronze_table_without_the_partition_is_refused(
    root: str, settings: Settings
) -> None:
    create_if_missing(bronze_uri(root, "region-data"), BRONZE_SCHEMA, settings)
    with pytest.raises(TableMismatchError, match="partition"):
        open_bronze(root, "region-data", settings)


def test_opening_bronze_twice_adds_no_commit(root: str, settings: Settings) -> None:
    open_bronze(root, "interchange-data", settings)
    open_bronze(root, "interchange-data", settings)
    assert version(bronze_uri(root, "interchange-data")) == 0


def test_naive_or_non_utc_times_are_refused() -> None:
    page = [Page(0, b"{}")]
    with pytest.raises(ValueError, match="ingested_at"):
        bronze_table("r", REGION_REALISED, CHUNK, page, REGULAR, datetime(2026, 12, 9))  # noqa: DTZ001
    with pytest.raises(ValueError, match="quarantined_at"):
        quarantine_table([], "r", datetime(2026, 12, 9))  # noqa: DTZ001


def test_table_uris_use_snake_case_dataset_names(root: str) -> None:
    assert bronze_uri(root, "region-data").endswith("/bronze/eia/region_data_pages")
    assert quarantine_uri(root, "interchange-data").endswith("/quarantine/eia/interchange_data")


# --- quarantine ---------------------------------------------------------------------------


def invalid_chunk() -> ParsedChunk:
    """Two invalid rows (a JSON number as value; a missing value-units) in a fuel-type page."""
    page = with_row_changed("fuel_type_data_p1", 0, value=5)
    body: dict[str, Any] = json.loads(page.body)
    del body["response"]["data"][1]["value-units"]
    return parse_chunk("fuel-type-data", [Page(0, json.dumps(body).encode())])


def test_invalid_records_are_stored_with_run_metadata(root: str, settings: Settings) -> None:
    parsed = invalid_chunk()
    assert len(parsed.quarantine) == 2
    table = open_quarantine(root, "fuel-type-data", settings)

    counts = merge_quarantine(table, parsed.quarantine, "run-1", INGESTED_AT)

    assert (counts.inserted, counts.updated) == (2, 0)
    rows = sorted(read_rows(table), key=lambda row: str(row["record_hash"]))
    assert sorted(str(r["record_hash"]) for r in rows) == sorted(
        r.record_hash for r in parsed.quarantine
    )
    by_hash = {r.record_hash: r for r in parsed.quarantine}
    for row in rows:
        source = by_hash[str(row["record_hash"])]
        assert row["route"] == "fuel-type-data"
        assert row["record"] == source.record
        assert row["reason"] == "invalid_record"
        assert row["detail"] == source.detail
        assert row["payload_hash"] == source.payload_hash
        assert row["page_offset"] == source.page_offset
        assert row["run_id"] == "run-1"
        assert row["quarantined_at"] == INGESTED_AT


def test_rerunning_the_same_chunk_adds_no_rows_and_no_commit(root: str, settings: Settings) -> None:
    """AC-18 (partial, T7): the second run adds no quarantine rows."""
    table = open_quarantine(root, "fuel-type-data", settings)
    merge_quarantine(table, invalid_chunk().quarantine, "run-1", INGESTED_AT)
    before_rows = read_rows(table)
    before_version = version(quarantine_uri(root, "fuel-type-data"))

    again = open_quarantine(root, "fuel-type-data", settings)
    counts = merge_quarantine(again, invalid_chunk().quarantine, "run-2", LATER)

    assert counts.inserted == 0
    assert read_rows(again) == before_rows  # first run's `run_id` and `quarantined_at` kept
    assert version(quarantine_uri(root, "fuel-type-data")) == before_version == 1


def test_a_new_record_in_a_second_run_is_added_and_the_old_one_kept(
    root: str, settings: Settings
) -> None:
    first, second = invalid_chunk().quarantine
    table = open_quarantine(root, "fuel-type-data", settings)
    merge_quarantine(table, [first], "run-1", INGESTED_AT)

    counts = merge_quarantine(table, [first, second], "run-2", LATER)

    assert counts.inserted == 1
    runs = {str(r["record_hash"]): r["run_id"] for r in read_rows(table)}
    assert runs == {first.record_hash: "run-1", second.record_hash: "run-2"}


def test_the_same_invalid_record_on_two_pages_is_stored_once(root: str, settings: Settings) -> None:
    """D-41: without the deduplication D-40 would refuse the source."""
    bad = with_row_changed("region_data_realised_p1", 0, value=5)
    parsed = parse_chunk("region-data", [bad, Page(5000, bad.body)])
    assert len(parsed.quarantine) == 2
    assert parsed.quarantine[0].record_hash == parsed.quarantine[1].record_hash
    assert parsed.quarantine[0].page_offset != parsed.quarantine[1].page_offset
    table = open_quarantine(root, "region-data", settings)

    with pytest.raises(MergeKeyError, match="repeats the key"):
        merge(table, quarantine_table(parsed.quarantine, "run-1", INGESTED_AT), QUARANTINE_KEYS)
    assert read_rows(table) == []

    counts = merge_quarantine(table, parsed.quarantine, "run-1", INGESTED_AT)

    assert counts.inserted == 1
    (row,) = read_rows(table)
    assert row["page_offset"] == 0  # the first copy is kept


def test_deduplication_keeps_the_first_in_order_and_distinguishes_routes() -> None:
    def record(route: str, digest: str, offset: int) -> QuarantineRecord:
        return QuarantineRecord(route, digest, "{}", "invalid_record", None, "p", offset)

    kept = deduplicate_quarantine(
        [
            record("region-data", "a", 0),
            record("region-data", "b", 1),
            record("region-data", "a", 2),
            record("fuel-type-data", "a", 3),
        ]
    )

    assert [(r.route, r.record_hash, r.page_offset) for r in kept] == [
        ("region-data", "a", 0),
        ("region-data", "b", 1),
        ("fuel-type-data", "a", 3),
    ]


def test_conflicting_duplicates_are_stored_with_their_reason(root: str, settings: Settings) -> None:
    first = with_row_changed("region_data_realised_p1", 0)
    body = json.loads(first.body)
    body["response"]["data"].append({**body["response"]["data"][0], "value": "1"})
    body["response"]["total"] = str(len(body["response"]["data"]))
    parsed = parse_chunk("region-data", [Page(0, json.dumps(body).encode())])
    assert [r.reason for r in parsed.quarantine] == ["conflicting_duplicate"] * 2
    table = open_quarantine(root, "region-data", settings)

    merge_quarantine(table, parsed.quarantine, "run-1", INGESTED_AT)
    merge_quarantine(table, parsed.quarantine, "run-2", LATER)

    rows = read_rows(table)
    assert len(rows) == 2
    assert {row["reason"] for row in rows} == {"conflicting_duplicate"}
    assert {row["detail"] for row in rows} == {None}


def test_nothing_to_quarantine_writes_nothing(root: str, settings: Settings) -> None:
    table = open_quarantine(root, "region-data", settings)

    counts = merge_quarantine(table, [], "run-1", INGESTED_AT)

    assert (counts.source_rows, counts.inserted, counts.updated) == (0, 0, 0)
    assert version(quarantine_uri(root, "region-data")) == 0


def test_a_clean_fixture_chunk_quarantines_nothing(root: str, settings: Settings) -> None:
    parsed = parse_chunk("interchange-data", fixture_pages("interchange_data_paged", 4))
    table = open_quarantine(root, "interchange-data", settings)

    merge_quarantine(table, parsed.quarantine, "run-1", INGESTED_AT)

    assert parsed.quarantine == ()
    assert read_rows(table) == []


def test_quarantine_stores_no_input_value_outside_the_record(root: str, settings: Settings) -> None:
    """`detail` has field names and error types only (parser contract); the record is data."""
    page = with_row_changed("fuel_type_data_p1", 0, value="secret-looking-text")
    parsed = parse_chunk("fuel-type-data", [page])
    table = open_quarantine(root, "fuel-type-data", settings)
    merge_quarantine(table, parsed.quarantine, "run-1", INGESTED_AT)

    (row,) = read_rows(table)

    assert "secret-looking-text" not in str(row["detail"])
    assert "secret-looking-text" in str(row["record"])


def test_the_quarantine_table_has_the_designed_schema(root: str, settings: Settings) -> None:
    table = open_quarantine(root, "region-data", settings)
    names = [field.name for field in table.schema().fields]
    assert names == [field.name for field in QUARANTINE_SCHEMA.fields]
    assert names == [
        "route",
        "record_hash",
        "record",
        "reason",
        "detail",
        "run_id",
        "payload_hash",
        "page_offset",
        "quarantined_at",
    ]
    assert table.metadata().partition_columns == []
