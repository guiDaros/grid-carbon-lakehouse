"""Bronze append and quarantine `MERGE` on local roots and Azurite (specs/002 T7).

Runs on the `storage_root` fixture: two local roots and `az://`. Each test works under its own
prefix, because the Azurite container is shared by the session. FR-5, FR-7, AC-12 (partial),
AC-18 (partial).
"""

import json
import secrets
from datetime import UTC, date, datetime
from pathlib import Path

import pytest
from arro3.core import Array, DataType, Table
from deltalake import DeltaTable

from gridcarbon.bronze import BRONZE_SCHEMA
from gridcarbon.config import Settings
from gridcarbon.delta_io import SourceSchemaError, TableMismatchError, append, read_rows
from gridcarbon.quarantine import merge_quarantine
from gridcarbon.sources.eia.client import Page
from gridcarbon.sources.eia.parser import parse_chunk
from gridcarbon.sources.eia.planner import FUEL_TYPE, REGION_REALISED
from gridcarbon.sources.eia.writers import (
    RunWindows,
    append_bronze,
    bronze_table,
    bronze_uri,
    open_bronze,
    open_quarantine,
    quarantine_uri,
)
from gridcarbon.storage import create_table, delta_storage_options
from gridcarbon.windows import TimeWindow

pytestmark = pytest.mark.integration

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "eia"
CHUNK = TimeWindow(datetime(2025, 1, 15, 18, tzinfo=UTC), datetime(2025, 1, 15, 21, tzinfo=UTC))
WINDOWS = RunWindows(requested=None, effective=CHUNK)
INGESTED_AT = datetime(2026, 12, 9, 23, 59, 59, 123456, tzinfo=UTC)
LATER = datetime(2026, 12, 10, 0, 0, 1, tzinfo=UTC)


@pytest.fixture
def root(storage_root: str) -> str:
    return f"{storage_root}/{secrets.token_hex(8)}"


def paged_pages() -> list[Page]:
    return [
        Page(10 * n, (FIXTURES / f"fuel_type_data_paged_p{n + 1}.json").read_bytes())
        for n in range(6)
    ]


def invalid_page(offset: int = 0) -> Page:
    body = json.loads((FIXTURES / "fuel_type_data_p1.json").read_bytes())
    body["response"]["data"][0]["value"] = 5  # a JSON number: invalid (D-50)
    return Page(offset, json.dumps(body).encode())


def version(uri: str, settings: Settings) -> int:
    options = delta_storage_options(uri, settings).get_secret_value()
    return DeltaTable(uri, storage_options=options).version()


def test_bronze_round_trip_partition_and_rerun(root: str, settings: Settings) -> None:
    pages = paged_pages()
    table = open_bronze(root, "fuel-type-data", settings)

    append_bronze(table, "run-1", FUEL_TYPE, CHUNK, pages, WINDOWS, INGESTED_AT, length=10)
    append_bronze(table, "run-2", FUEL_TYPE, CHUNK, pages, WINDOWS, LATER, length=10)

    reopened = open_bronze(root, "fuel-type-data", settings)
    rows = read_rows(reopened)
    assert len(rows) == 12  # bronze appends again on a rerun
    first = sorted(
        (r for r in rows if r["run_id"] == "run-1"), key=lambda r: int(str(r["page_offset"]))
    )
    for page, row in zip(pages, first, strict=True):
        payload = row["payload"]
        assert isinstance(payload, str)
        assert payload.encode("utf-8") == page.body
    assert {r["ingestion_date"] for r in rows} == {date(2026, 12, 9), date(2026, 12, 10)}
    assert {r["ingested_at"] for r in rows} == {INGESTED_AT, LATER}
    assert reopened.metadata().partition_columns == ["ingestion_date"]
    assert version(bronze_uri(root, "fuel-type-data"), settings) == 2


def test_bronze_refuses_a_schema_mismatch_and_writes_nothing(root: str, settings: Settings) -> None:
    table = open_bronze(root, "region-data", settings)
    other = bronze_table(
        "run-1",
        REGION_REALISED,
        CHUNK,
        [Page(0, (FIXTURES / "region_data_realised_p1.json").read_bytes())],
        WINDOWS,
        INGESTED_AT,
    )
    append(table, other)  # the right schema works

    index = other.column_names.index("page_offset")
    columns = [
        Array([0], DataType.int64()).cast(DataType.int32())
        if i == index
        else other.column(i).chunks[0]
        for i in range(len(other.column_names))
    ]
    with pytest.raises(SourceSchemaError, match="page_offset"):
        append(table, Table.from_arrays(columns, names=other.column_names))

    assert version(bronze_uri(root, "region-data"), settings) == 1


def test_an_existing_unpartitioned_bronze_table_is_refused(root: str, settings: Settings) -> None:
    create_table(bronze_uri(root, "region-data"), BRONZE_SCHEMA, settings)
    with pytest.raises(TableMismatchError, match="partition"):
        open_bronze(root, "region-data", settings)


def test_quarantine_rerun_adds_no_rows_and_no_commit(root: str, settings: Settings) -> None:
    """AC-18 (partial): a second run of the same chunk adds nothing to quarantine."""
    records = parse_chunk("fuel-type-data", [invalid_page()]).quarantine
    assert len(records) == 1
    uri = quarantine_uri(root, "fuel-type-data")

    first = merge_quarantine(
        open_quarantine(root, "fuel-type-data", settings), records, "run-1", INGESTED_AT
    )
    after_first = version(uri, settings)
    table = open_quarantine(root, "fuel-type-data", settings)
    rows_after_first = read_rows(table)
    second = merge_quarantine(table, records, "run-2", LATER)

    assert (first.inserted, second.inserted) == (1, 0)
    assert version(uri, settings) == after_first == 1
    assert read_rows(open_quarantine(root, "fuel-type-data", settings)) == rows_after_first
    assert rows_after_first[0]["run_id"] == "run-1"
    assert rows_after_first[0]["quarantined_at"] == INGESTED_AT


def test_the_same_invalid_record_on_two_pages_is_stored_once(root: str, settings: Settings) -> None:
    records = parse_chunk("fuel-type-data", [invalid_page(0), invalid_page(5000)]).quarantine
    assert len(records) == 2

    counts = merge_quarantine(
        open_quarantine(root, "fuel-type-data", settings), records, "run-1", INGESTED_AT
    )

    assert counts.inserted == 1
    assert len(read_rows(open_quarantine(root, "fuel-type-data", settings))) == 1
