"""Silver `MERGE` of the three EIA tables (specs/002, T8).

FR-8, FR-9, AC-5 (partial), AC-6 (partial), AC-7 (partial: the flag; watermarks are T9a),
AC-12 (silver half), AC-20. Tables are local, under `tmp_path`. Rows come from the recorded
fixtures through `parse_chunk`; a revision is the same fixture with a value changed in memory
(the files are never modified).
"""

import json
from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import pytest
from deltalake import DeltaTable

from gridcarbon.config import Settings, load_settings
from gridcarbon.delta_io import MergeCounts, MergeKeyError, read_rows
from gridcarbon.quarantine import check_quarantine_share, merge_quarantine
from gridcarbon.sources.eia.client import Page
from gridcarbon.sources.eia.parser import SilverRow, parse_chunk
from gridcarbon.sources.eia.writers import (
    merge_silver,
    open_quarantine,
    open_silver,
    quarantine_uri,
    silver_keys,
    silver_schema,
    silver_table,
    silver_uri,
)

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "eia"
FIRST_RUN = datetime(2026, 12, 9, 10, 0, 0, 123456, tzinfo=UTC)
SECOND_RUN = FIRST_RUN + timedelta(hours=1)
THIRD_RUN = FIRST_RUN + timedelta(hours=2)

REGION = "region-data"
FUEL = "fuel-type-data"
INTERCHANGE = "interchange-data"
# (route, recorded fixture)
TABLES = [
    pytest.param(REGION, "region_data_realised_p1", id="region_hourly"),
    pytest.param(FUEL, "fuel_type_data_p1", id="fuel_type_hourly"),
    pytest.param(INTERCHANGE, "interchange_data_p1", id="interchange_hourly"),
]

Key = tuple[str, str, datetime]
Edit = Callable[[list[dict[str, object]]], None]


@pytest.fixture
def settings(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Settings:
    monkeypatch.setenv("GRIDCARBON_STORAGE_URI", str(tmp_path / "lake"))
    return load_settings()


@pytest.fixture
def root(settings: Settings) -> str:
    return settings.require_storage_uri()


def silver_rows(name: str, route: str, edit: Edit | None = None) -> list[SilverRow]:
    """The silver rows of a recorded page; `edit` changes its records in memory first."""
    body = json.loads((FIXTURES / f"{name}.json").read_bytes())
    if edit is not None:
        edit(body["response"]["data"])
    parsed = parse_chunk(route, [Page(0, json.dumps(body).encode())])
    assert parsed.quarantine == ()
    return list(parsed.silver)


def set_value(index: int, value: str | None) -> Edit:
    def edit(records: list[dict[str, object]]) -> None:
        records[index]["value"] = value

    return edit


def set_units(index: int, units: str | None) -> Edit:
    def edit(records: list[dict[str, object]]) -> None:
        records[index]["value-units"] = units

    return edit


def key_of(row: SilverRow) -> Key:
    return (*row.facets, row.period_start_utc)


def stored(root: str, route: str) -> dict[Key, dict[str, object]]:
    """Silver rows by natural key, read on a new handle."""
    rows = read_rows(DeltaTable(silver_uri(root, route)))
    first, second, period_column = silver_keys(route)
    keyed: dict[Key, dict[str, object]] = {}
    for row in rows:
        period = row[period_column]
        assert isinstance(period, datetime)
        keyed[(str(row[first]), str(row[second]), period)] = row
    assert len(keyed) == len(rows)  # one row per key
    return keyed


def version(root: str, route: str) -> int:
    return DeltaTable(silver_uri(root, route)).version()


def run(
    root: str,
    settings: Settings,
    route: str,
    rows: list[SilverRow],
    run_id: str,
    run_at: datetime,
) -> MergeCounts:
    table = open_silver(root, route, settings)
    return merge_silver(table, route, rows, run_id, run_at)


# --- first load ---------------------------------------------------------------------------


@pytest.mark.parametrize(("route", "name"), TABLES)
def test_new_rows_are_inserted_with_their_metadata(
    root: str, settings: Settings, route: str, name: str
) -> None:
    rows = silver_rows(name, route)

    counts = run(root, settings, route, rows, "run-1", FIRST_RUN)

    assert (counts.source_rows, counts.inserted, counts.updated) == (len(rows), len(rows), 0)
    table = stored(root, route)
    assert set(table) == {key_of(row) for row in rows}
    for row in rows:
        got = table[key_of(row)]
        assert got["value"] == row.value
        assert got["units"] == row.units
        assert got["value_hash"] == row.value_hash
        assert got["first_seen_at"] == FIRST_RUN  # microseconds kept, UTC
        assert got["last_updated_at"] == FIRST_RUN
        assert got["revision_count"] == 0
        assert got["last_run_id"] == "run-1"
        assert got["period_start_utc"] == row.period_start_utc


@pytest.mark.parametrize(("route", "name"), TABLES)
def test_each_table_has_the_designed_columns_keys_and_no_partition(
    root: str, settings: Settings, route: str, name: str
) -> None:
    del name
    table = open_silver(root, route, settings)
    facets = {REGION: ("respondent", "type"), FUEL: ("respondent", "fueltype")}.get(
        route, ("fromba", "toba")
    )
    tail = ["value_hash", "first_seen_at", "last_updated_at", "revision_count", "last_run_id"]
    flag = ["is_forecast"] if route == REGION else []
    assert [f.name for f in table.schema().fields] == [
        *facets,
        "period_start_utc",
        "value",
        "units",
        *flag,
        *tail,
    ]
    assert silver_keys(route) == (*facets, "period_start_utc")
    assert table.metadata().partition_columns == []
    assert table.protocol().min_writer_version == 2
    nullable = {f.name for f in table.schema().fields if f.nullable}
    assert nullable == {"value", "units"}


def test_the_three_tables_have_their_own_dataset_names(root: str) -> None:
    assert silver_uri(root, REGION).endswith("/silver/eia/region_hourly")
    assert silver_uri(root, FUEL).endswith("/silver/eia/fuel_type_hourly")
    assert silver_uri(root, INTERCHANGE).endswith("/silver/eia/interchange_hourly")


# --- rerun --------------------------------------------------------------------------------


@pytest.mark.parametrize(("route", "name"), TABLES)
def test_the_same_window_twice_inserts_and_updates_nothing(
    root: str, settings: Settings, route: str, name: str
) -> None:
    """AC-5 (partial) and AC-20: the second run changes nothing, metadata included."""
    rows = silver_rows(name, route)
    run(root, settings, route, rows, "run-1", FIRST_RUN)
    before_rows = stored(root, route)
    before_version = version(root, route)

    counts = run(root, settings, route, silver_rows(name, route), "run-2", SECOND_RUN)

    assert (counts.source_rows, counts.inserted, counts.updated) == (len(rows), 0, 0)
    assert stored(root, route) == before_rows  # `last_run_id` and `last_updated_at` are run 1's
    assert version(root, route) == before_version


def test_an_empty_chunk_writes_nothing(root: str, settings: Settings) -> None:
    table = open_silver(root, REGION, settings)

    counts = merge_silver(table, REGION, [], "run-1", FIRST_RUN)

    assert (counts.source_rows, counts.inserted, counts.updated) == (0, 0, 0)
    assert version(root, REGION) == 0
    assert stored(root, REGION) == {}


# --- revisions ----------------------------------------------------------------------------


@pytest.mark.parametrize(("route", "name"), TABLES)
def test_a_revised_value_updates_exactly_that_row(
    root: str, settings: Settings, route: str, name: str
) -> None:
    """AC-6 and AC-20: one row, new value; `first_seen_at` kept; the others untouched."""
    original = silver_rows(name, route)
    run(root, settings, route, original, "run-1", FIRST_RUN)
    before = stored(root, route)
    revised = silver_rows(name, route, set_value(3, "123456.5"))
    assert revised[3].value == 123456.5

    counts = run(root, settings, route, revised, "run-2", SECOND_RUN)

    assert (counts.source_rows, counts.inserted, counts.updated) == (len(original), 0, 1)
    after = stored(root, route)
    assert set(after) == set(before)
    changed = key_of(original[3])
    for key, row in after.items():
        if key != changed:
            assert row == before[key]
    got = after[changed]
    assert got["value"] == 123456.5
    assert got["units"] == original[3].units
    assert got["value_hash"] == revised[3].value_hash != original[3].value_hash
    assert got["revision_count"] == 1
    assert got["first_seen_at"] == FIRST_RUN
    assert got["last_updated_at"] == SECOND_RUN
    assert got["last_run_id"] == "run-2"
    assert version(root, route) == 2  # create, insert, one update


def test_a_second_revision_counts_two_and_a_rerun_of_it_changes_nothing(
    root: str, settings: Settings
) -> None:
    name = "region_data_realised_p1"
    run(root, settings, REGION, silver_rows(name, REGION), "run-1", FIRST_RUN)
    run(root, settings, REGION, silver_rows(name, REGION, set_value(0, "1")), "run-2", SECOND_RUN)

    third = silver_rows(name, REGION, set_value(0, "2"))
    run(root, settings, REGION, third, "run-3", THIRD_RUN)

    got = stored(root, REGION)[key_of(third[0])]
    assert got["value"] == 2.0
    assert got["revision_count"] == 2
    assert got["first_seen_at"] == FIRST_RUN
    assert got["last_updated_at"] == THIRD_RUN
    assert got["last_run_id"] == "run-3"

    before = stored(root, REGION)
    counts = run(root, settings, REGION, third, "run-4", THIRD_RUN + timedelta(hours=1))
    assert counts.updated == 0
    assert stored(root, REGION) == before


def test_going_back_to_an_earlier_value_is_a_revision_too(root: str, settings: Settings) -> None:
    name = "region_data_realised_p1"
    original = silver_rows(name, REGION)
    run(root, settings, REGION, original, "run-1", FIRST_RUN)
    run(root, settings, REGION, silver_rows(name, REGION, set_value(0, "1")), "run-2", SECOND_RUN)

    run(root, settings, REGION, original, "run-3", THIRD_RUN)

    got = stored(root, REGION)[key_of(original[0])]
    assert (got["value"], got["revision_count"]) == (original[0].value, 2)


@pytest.mark.parametrize(("route", "name"), TABLES)
def test_a_value_that_becomes_null_and_back_is_a_revision_each_time(
    root: str, settings: Settings, route: str, name: str
) -> None:
    original = silver_rows(name, route)
    run(root, settings, route, original, "run-1", FIRST_RUN)
    key = key_of(original[0])

    nulled = silver_rows(name, route, set_value(0, None))
    assert nulled[0].value is None
    counts = run(root, settings, route, nulled, "run-2", SECOND_RUN)

    assert counts.updated == 1
    got = stored(root, route)[key]
    assert (got["value"], got["revision_count"], got["last_run_id"]) == (None, 1, "run-2")
    assert got["units"] == original[0].units

    again = run(root, settings, route, nulled, "run-3", THIRD_RUN)
    assert again.updated == 0  # null equals null: not a change

    back = run(root, settings, route, original, "run-4", THIRD_RUN + timedelta(hours=1))
    assert back.updated == 1
    got = stored(root, route)[key]
    assert (got["value"], got["revision_count"], got["first_seen_at"]) == (
        original[0].value,
        2,
        FIRST_RUN,
    )


def test_a_row_that_arrives_null_and_gets_its_value_later(root: str, settings: Settings) -> None:
    name = "fuel_type_data_p1"
    nulled = silver_rows(name, FUEL, set_value(5, None))
    run(root, settings, FUEL, nulled, "run-1", FIRST_RUN)
    key = key_of(nulled[5])
    assert stored(root, FUEL)[key]["value"] is None

    filled = silver_rows(name, FUEL)
    counts = run(root, settings, FUEL, filled, "run-2", SECOND_RUN)

    assert counts.updated == 1
    got = stored(root, FUEL)[key]
    assert (got["value"], got["revision_count"]) == (filled[5].value, 1)
    assert got["last_updated_at"] == SECOND_RUN


def test_a_change_of_units_alone_is_a_revision(root: str, settings: Settings) -> None:
    name = "interchange_data_p1"
    original = silver_rows(name, INTERCHANGE)
    run(root, settings, INTERCHANGE, original, "run-1", FIRST_RUN)

    changed = silver_rows(name, INTERCHANGE, set_units(2, "kilowatthours"))
    counts = run(root, settings, INTERCHANGE, changed, "run-2", SECOND_RUN)

    assert counts.updated == 1
    got = stored(root, INTERCHANGE)[key_of(original[2])]
    assert (got["units"], got["value"], got["revision_count"]) == (
        "kilowatthours",
        original[2].value,
        1,
    )


def test_rows_that_differ_only_in_one_key_part_are_distinct(root: str, settings: Settings) -> None:
    """(CISO, D) and (CISO, NG) at one hour are two rows; revising one leaves the other."""
    rows = silver_rows("region_data_realised_p1", REGION)
    d, ng = rows[0], rows[1]
    assert d.period_start_utc == ng.period_start_utc and d.facets[0] == ng.facets[0]
    run(root, settings, REGION, rows, "run-1", FIRST_RUN)

    run(root, settings, REGION, [replace(d, value=1.0, value_hash="x")], "run-2", SECOND_RUN)

    table = stored(root, REGION)
    assert table[key_of(d)]["revision_count"] == 1
    assert table[key_of(ng)]["revision_count"] == 0
    assert table[key_of(ng)]["value"] == ng.value


def test_rows_of_a_later_window_are_added_beside_the_old_ones(
    root: str, settings: Settings
) -> None:
    rows = silver_rows("region_data_realised_p1", REGION)
    run(root, settings, REGION, rows[:6], "run-1", FIRST_RUN)

    counts = run(root, settings, REGION, rows, "run-2", SECOND_RUN)

    assert (counts.inserted, counts.updated) == (6, 0)
    table = stored(root, REGION)
    assert len(table) == 12
    assert table[key_of(rows[0])]["first_seen_at"] == FIRST_RUN
    assert table[key_of(rows[0])]["last_run_id"] == "run-1"
    assert table[key_of(rows[11])]["first_seen_at"] == SECOND_RUN


# --- forecast flag ------------------------------------------------------------------------


def test_the_flag_tells_forecast_rows_from_realised_ones_in_one_table(
    root: str, settings: Settings
) -> None:
    """FR-9, AC-7 (partial): `DF` and `D`/`NG` share `region_hourly`."""
    realised = silver_rows("region_data_realised_p1", REGION)
    forecast = silver_rows("region_data_forecast_p1", REGION)
    run(root, settings, REGION, realised, "run-1", FIRST_RUN)
    run(root, settings, REGION, forecast, "run-1", FIRST_RUN)

    table = stored(root, REGION)

    assert len(table) == len(realised) + len(forecast)
    assert {k[1] for k in table if table[k]["is_forecast"]} == {"DF"}
    assert {k[1] for k in table if not table[k]["is_forecast"]} == {"D", "NG"}
    assert all(table[key_of(row)]["is_forecast"] is True for row in forecast)
    assert all(table[key_of(row)]["is_forecast"] is False for row in realised)


def test_a_forecast_revision_keeps_the_flag(root: str, settings: Settings) -> None:
    name = "region_data_forecast_p1"
    original = silver_rows(name, REGION)
    run(root, settings, REGION, original, "run-1", FIRST_RUN)

    revised = silver_rows(name, REGION, set_value(0, "1"))
    counts = run(root, settings, REGION, revised, "run-2", SECOND_RUN)

    assert counts.updated == 1
    got = stored(root, REGION)[key_of(original[0])]
    assert (got["is_forecast"], got["revision_count"], got["value"]) == (True, 1, 1.0)


def test_only_region_hourly_has_the_flag() -> None:
    assert "is_forecast" in silver_schema(REGION).to_arrow().names
    assert "is_forecast" not in silver_schema(FUEL).to_arrow().names
    assert "is_forecast" not in silver_schema(INTERCHANGE).to_arrow().names


# --- quarantine and silver (AC-12) --------------------------------------------------------


def test_valid_rows_reach_silver_when_one_record_is_quarantined(
    root: str, settings: Settings
) -> None:
    """AC-12, silver half: 1 invalid of 51 records is 2%, under the D-51 limit."""
    body = json.loads((FIXTURES / "fuel_type_data_p1.json").read_bytes())
    body["response"]["data"][0]["value"] = 5  # a JSON number: invalid (D-50)
    parsed = parse_chunk(FUEL, [Page(0, json.dumps(body).encode())])
    assert (parsed.rows_read, len(parsed.silver), len(parsed.quarantine)) == (51, 50, 1)
    check_quarantine_share(FUEL, parsed.rows_read, len(parsed.quarantine))  # does not raise

    merge_quarantine(open_quarantine(root, FUEL, settings), parsed.quarantine, "run-1", FIRST_RUN)
    counts = run(root, settings, FUEL, list(parsed.silver), "run-1", FIRST_RUN)

    assert counts.inserted == 50
    table = stored(root, FUEL)
    assert len(table) == 50
    assert all(row["revision_count"] == 0 for row in table.values())
    assert len(read_rows(DeltaTable(quarantine_uri(root, FUEL)))) == 1


# --- refusals -----------------------------------------------------------------------------


def test_a_row_of_another_route_is_refused() -> None:
    fuel = silver_rows("fuel_type_data_p1", FUEL)
    with pytest.raises(ValueError, match="route region-data"):
        silver_table(REGION, fuel, "run-1", FIRST_RUN)


def test_a_naive_run_time_is_refused() -> None:
    rows = silver_rows("fuel_type_data_p1", FUEL)
    with pytest.raises(ValueError, match="run_at"):
        silver_table(FUEL, rows, "run-1", datetime(2026, 12, 9, 10))  # noqa: DTZ001


def test_a_non_utc_run_time_is_refused() -> None:
    rows = silver_rows("fuel_type_data_p1", FUEL)
    plus_two = FIRST_RUN.astimezone(timezone(timedelta(hours=2)))
    with pytest.raises(ValueError, match="run_at"):
        silver_table(FUEL, rows, "run-1", plus_two)


def test_a_repeated_key_in_one_chunk_is_refused_and_writes_nothing(
    root: str, settings: Settings
) -> None:
    """D-40 backs up the parser's uniqueness guarantee."""
    rows = silver_rows("fuel_type_data_p1", FUEL)
    table = open_silver(root, FUEL, settings)

    with pytest.raises(MergeKeyError, match="repeats the key"):
        merge_silver(table, FUEL, [*rows, rows[0]], "run-1", FIRST_RUN)

    assert version(root, FUEL) == 0
    assert stored(root, FUEL) == {}


def test_the_revision_counter_does_not_change_the_table_type(root: str, settings: Settings) -> None:
    """`target.revision_count + 1` stays a 32-bit integer after an update."""
    name = "region_data_realised_p1"
    run(root, settings, REGION, silver_rows(name, REGION), "run-1", FIRST_RUN)
    run(root, settings, REGION, silver_rows(name, REGION, set_value(0, "1")), "run-2", SECOND_RUN)

    reopened = DeltaTable(silver_uri(root, REGION))
    field = {f.name: f for f in reopened.schema().fields}["revision_count"]
    assert "integer" in str(field.type)
    assert reopened.metadata().partition_columns == []
