"""ENTSO-E bronze, quarantine and silver writers (specs/003, T6a, T6b).

FR-6, FR-7, FR-13, NFR-7; AC-7, AC-8, AC-15 (part), AC-16, AC-17. Local Delta tables and the
sanitized fixtures; the orchestration is in `test_entsoe_ingest.py`.
"""

import hashlib
import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from deltalake import DeltaTable
from entsoe_ingest_support import FAKE_TOKEN, table_rows, table_version
from entsoe_parser_support import (
    DE_LU,
    GENERATION,
    LOAD,
    PRICE,
    document,
    load_series,
    period,
    point,
    price_series,
    recorded,
)

from gridcarbon.bronze import BRONZE_SCHEMA
from gridcarbon.config import Settings, load_settings
from gridcarbon.delta_io import SourceSchemaError, merge
from gridcarbon.hashing import value_hash
from gridcarbon.quarantine import merge_quarantine
from gridcarbon.sources.entsoe.config import DATASETS
from gridcarbon.sources.entsoe.parser import SilverRow, parse_chunk
from gridcarbon.sources.entsoe.writers import (
    append_bronze,
    bronze_table,
    bronze_uri,
    merge_silver,
    open_bronze,
    open_quarantine,
    open_silver,
    quarantine_uri,
    silver_keys,
    silver_schema,
    silver_table,
    silver_uri,
)
from gridcarbon.windows import TimeWindow

FIRST = datetime(2026, 12, 17, 10, 0, 0, 123456, tzinfo=UTC)
SECOND = FIRST + timedelta(hours=1)
THIRD = FIRST + timedelta(hours=2)
CHUNK = TimeWindow(datetime(2026, 12, 12, tzinfo=UTC), datetime(2026, 12, 16, tzinfo=UTC))
EFFECTIVE = CHUNK
REQUESTED = TimeWindow(datetime(2026, 12, 15, tzinfo=UTC), datetime(2026, 12, 16, tzinfo=UTC))

CASES = [
    pytest.param(LOAD, "actual_load_de_lu", id="actual_load"),
    pytest.param(GENERATION, "generation_by_type_fr", id="generation_by_type"),
    pytest.param(PRICE, "day_ahead_price_de_lu", id="day_ahead_price"),
]


@pytest.fixture
def settings(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Settings:
    monkeypatch.setenv("GRIDCARBON_STORAGE_URI", str(tmp_path / "lake"))
    return load_settings()


@pytest.fixture
def root(settings: Settings) -> str:
    return settings.require_storage_uri()


def rows_of(case: str) -> list[SilverRow]:
    fixture = recorded(case)
    parsed = parse_chunk(fixture.dataset, fixture.zone, fixture.body)
    assert parsed.quarantine == ()
    return list(parsed.silver)


def key_of(row: SilverRow, keys: tuple[str, ...]) -> tuple[object, ...]:
    return tuple(getattr(row, key) for key in keys)


# --- bronze (T6a) ---------------------------------------------------------------------------------


def test_bronze_payload_round_trips_the_body_and_params_hold_no_token() -> None:
    """AC-7: the payload encoded as UTF-8 equals the bytes received."""
    fixture = recorded("actual_load_de_lu")

    data = bronze_table(
        "run-1", fixture.dataset, fixture.zone, CHUNK, fixture.body, REQUESTED, EFFECTIVE, FIRST
    )

    assert data.schema.names == BRONZE_SCHEMA.to_arrow().names
    # Not the timestamp columns: Arrow's `to_pylist()` builds `ZoneInfo("UTC")` for them, which
    # needs the system time-zone database (absent on Windows, no `tzdata` dependency).
    names = [
        n for n in data.schema.names if "timestamp" not in str(data.schema.field(n).type).lower()
    ]
    row = {name: data.column(name).to_pylist()[0] for name in names}
    assert row["payload"].encode("utf-8") == fixture.body
    assert row["payload_hash"] == hashlib.sha256(fixture.body).hexdigest()
    assert json.loads(row["params"]) == [
        ["documentType", "A65"],
        ["outBiddingZone_Domain", "10Y1001A1001A82H"],
        ["periodEnd", "202612160000"],
        ["periodStart", "202612120000"],
        ["processType", "A16"],
    ]
    assert "securityToken" not in row["params"] and FAKE_TOKEN not in row["params"]
    assert (row["source"], row["route"], row["page_offset"], row["http_status"]) == (
        "entsoe",
        "actual_load",
        0,
        200,
    )


def test_bronze_refuses_a_body_that_is_not_utf8() -> None:
    with pytest.raises(UnicodeDecodeError):
        bronze_table("run-1", LOAD, DE_LU, CHUNK, b"\xff\xfe", None, EFFECTIVE, FIRST)


def test_bronze_is_partitioned_by_day_and_a_rerun_appends_only_bronze(
    root: str, settings: Settings
) -> None:
    """FR-6, AC-15: bronze appends on every run; silver and quarantine do not move."""
    fixture = recorded("actual_load_de_lu")
    silver_rows = rows_of("actual_load_de_lu")

    def one_run(run_id: str, at: datetime) -> None:
        append_bronze(
            open_bronze(root, LOAD, settings),
            run_id,
            LOAD,
            DE_LU,
            CHUNK,
            fixture.body,
            None,
            EFFECTIVE,
            at,
        )
        merge_silver(open_silver(root, LOAD, settings), LOAD, silver_rows, run_id, at)
        merge_quarantine(open_quarantine(root, LOAD, settings), [], run_id, at)

    one_run("run-1", FIRST)
    silver_version = table_version(silver_uri(root, LOAD))
    one_run("run-2", SECOND)

    bronze = table_rows(bronze_uri(root, LOAD))
    assert [r["run_id"] for r in bronze] == ["run-1", "run-2"]
    assert {r["payload_hash"] for r in bronze} == {hashlib.sha256(fixture.body).hexdigest()}
    assert (bronze[0]["requested_start"], bronze[0]["requested_end"]) == (None, None)
    assert DeltaTable(bronze_uri(root, LOAD)).metadata().partition_columns == ["ingestion_date"]
    assert table_version(silver_uri(root, LOAD)) == silver_version == 1
    assert table_rows(quarantine_uri(root, LOAD)) == []


# --- silver (T6b) ---------------------------------------------------------------------------------


def test_the_silver_schema_has_the_columns_and_key_of_d33() -> None:
    for each in DATASETS:
        schema = silver_schema(each)
        names = [field.name for field in schema.fields]
        assert names[: len(silver_keys(each))] == list(silver_keys(each))
        assert names[len(silver_keys(each)) :] == [
            "value",
            "units",
            "value_hash",
            "first_seen_at",
            "last_updated_at",
            "revision_count",
            "last_run_id",
        ]
        assert all(not field.nullable for field in schema.fields)
    assert silver_keys(LOAD) == ("zone", "period_start_utc", "resolution")
    assert silver_keys(GENERATION) == (
        "zone",
        "psr_type",
        "direction",
        "period_start_utc",
        "resolution",
    )
    assert silver_keys(PRICE) == ("zone", "sequence", "period_start_utc", "resolution")


@pytest.mark.parametrize(("dataset", "case"), CASES)
def test_insert_then_the_same_window_again_changes_nothing(
    root: str, settings: Settings, dataset: object, case: str
) -> None:
    """AC-15, NFR-7: the rerun is no update, no insert and no commit."""
    fixture = recorded(case)
    rows = rows_of(case)
    table = silver_uri(root, fixture.dataset)

    first = merge_silver(
        open_silver(root, fixture.dataset, settings), fixture.dataset, rows, "run-1", FIRST
    )
    after_first = table_rows(table)
    rerun = merge_silver(
        open_silver(root, fixture.dataset, settings), fixture.dataset, rows, "run-2", SECOND
    )

    assert (first.inserted, first.updated) == (len(rows), 0)
    assert (rerun.inserted, rerun.updated) == (0, 0)
    assert table_rows(table) == after_first
    assert table_version(table) == 1  # created at 0, one insert, nothing after
    assert {r["revision_count"] for r in after_first} == {0}
    assert {r["first_seen_at"] for r in after_first} == {FIRST}
    assert {r["last_updated_at"] for r in after_first} == {FIRST}
    assert {r["last_run_id"] for r in after_first} == {"run-1"}


@pytest.mark.parametrize(("dataset", "case"), CASES)
def test_a_revised_value_updates_one_row_and_keeps_the_rest(
    root: str, settings: Settings, dataset: object, case: str
) -> None:
    """AC-16: one row has the new value; `first_seen_at` is unchanged; the counter grows."""
    fixture = recorded(case)
    keys = silver_keys(fixture.dataset)
    rows = rows_of(case)
    merge_silver(
        open_silver(root, fixture.dataset, settings), fixture.dataset, rows, "run-1", FIRST
    )
    before = {tuple(r[k] for k in keys): r for r in table_rows(silver_uri(root, fixture.dataset))}

    target = rows[5]
    revised = [replace(target, value=4321.5, value_hash=value_hash(4321.5, target.units))]
    update = merge_silver(
        open_silver(root, fixture.dataset, settings), fixture.dataset, revised, "run-2", SECOND
    )

    assert (update.inserted, update.updated) == (0, 1)
    after = {tuple(r[k] for k in keys): r for r in table_rows(silver_uri(root, fixture.dataset))}
    changed = key_of(target, keys)
    assert {k: v for k, v in after.items() if k != changed} == {
        k: v for k, v in before.items() if k != changed
    }
    row = after[changed]
    assert (row["value"], row["revision_count"], row["last_run_id"]) == (4321.5, 1, "run-2")
    assert (row["first_seen_at"], row["last_updated_at"]) == (FIRST, SECOND)
    assert table_version(silver_uri(root, fixture.dataset)) == 2

    # A different unit is a revision too: `units` is part of the hash.
    unit = [replace(target, units="KAW", value_hash=value_hash(target.value, "KAW"))]
    merge_silver(
        open_silver(root, fixture.dataset, settings), fixture.dataset, unit, "run-3", THIRD
    )
    last = {tuple(r[k] for k in keys): r for r in table_rows(silver_uri(root, fixture.dataset))}[
        changed
    ]
    assert (last["units"], last["revision_count"]) == ("KAW", 2)


def test_a_negative_price_reaches_silver_unchanged(root: str, settings: Settings) -> None:
    """AC-17."""
    body = document(
        price_series(
            [
                period(
                    "2026-12-15T00:00Z",
                    "2026-12-15T01:00Z",
                    "PT60M",
                    [point(1, "-12.34", "price.amount")],
                )
            ],
            curve="A01",
        ),
        root="Publication_MarketDocument",
    )
    parsed = parse_chunk(PRICE, DE_LU, body)

    merge_silver(open_silver(root, PRICE, settings), PRICE, parsed.silver, "run-1", FIRST)

    (row,) = table_rows(silver_uri(root, PRICE))
    assert (row["value"], row["units"], row["sequence"]) == (-12.34, "EUR/MWH", "")


def test_two_resolutions_at_one_start_are_two_rows(root: str, settings: Settings) -> None:
    """AC-8, D-9: `resolution` is part of the key."""
    start = "2026-12-15T00:00Z"
    body = document(
        load_series(
            [
                period(start, "2026-12-15T01:00Z", "PT60M", [point(1, "100")]),
                period(start, "2026-12-15T00:15Z", "PT15M", [point(1, "90")]),
            ],
            "A01",
        )
    )
    parsed = parse_chunk(LOAD, DE_LU, body)

    merge_silver(open_silver(root, LOAD, settings), LOAD, parsed.silver, "run-1", FIRST)

    rows = table_rows(silver_uri(root, LOAD))
    assert {(r["period_start_utc"], r["resolution"], r["value"]) for r in rows} == {
        (datetime(2026, 12, 15, tzinfo=UTC), "PT60M", 100.0),
        (datetime(2026, 12, 15, tzinfo=UTC), "PT15M", 90.0),
    }


def test_two_sequences_and_two_directions_are_separate_rows(root: str, settings: Settings) -> None:
    """D-33: DE-LU prices (sequence 1 and 2) and generation versus consumption of one type."""
    prices = rows_of("day_ahead_price_de_lu")
    merge_silver(open_silver(root, PRICE, settings), PRICE, prices, "run-1", FIRST)
    stored = table_rows(silver_uri(root, PRICE))
    assert len(stored) == len(prices) == 384
    assert {r["sequence"] for r in stored} == {"1", "2"}

    generation = rows_of("generation_by_type_es")
    merge_silver(open_silver(root, GENERATION, settings), GENERATION, generation, "run-1", FIRST)
    stored = table_rows(silver_uri(root, GENERATION))
    assert len(stored) == len(generation)
    both = {
        (r["psr_type"], r["period_start_utc"]) for r in stored if r["direction"] == "consumption"
    } & {(r["psr_type"], r["period_start_utc"]) for r in stored if r["direction"] == "generation"}
    assert both  # a production type published in both directions for one interval


def test_the_silver_source_refuses_a_series_column_its_table_lacks() -> None:
    """A `sequence` in `actual_load` would silently merge two series into one key."""
    (row, *_) = rows_of("actual_load_de_lu")

    with pytest.raises(ValueError, match="sequence"):
        silver_table(LOAD, [replace(row, sequence="2")], "run-1", FIRST)
    with pytest.raises(ValueError, match="UTC"):
        silver_table(LOAD, [row], "run-1", datetime(2026, 12, 17))  # noqa: DTZ001


def test_merge_silver_with_no_rows_writes_nothing(root: str, settings: Settings) -> None:
    counts = merge_silver(open_silver(root, LOAD, settings), LOAD, [], "run-1", FIRST)

    assert (counts.source_rows, counts.inserted, counts.updated) == (0, 0, 0)
    assert table_version(silver_uri(root, LOAD)) == 0  # created, not committed to


def test_a_source_of_another_datasets_schema_is_refused(root: str, settings: Settings) -> None:
    """A price table fed to the load table: the Arrow schema differs, nothing is written."""
    prices = silver_table(PRICE, rows_of("day_ahead_price_fr"), "run-1", FIRST)

    with pytest.raises(SourceSchemaError):
        merge(open_silver(root, LOAD, settings), prices, silver_keys(LOAD))

    assert table_rows(silver_uri(root, LOAD)) == []
