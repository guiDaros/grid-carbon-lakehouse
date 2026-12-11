"""Silver `MERGE` on local roots and Azurite (specs/002 T8).

FR-8, FR-9, AC-5 (partial), AC-6 (partial), AC-7 (partial), AC-12 (silver half), AC-20. Runs on
the `storage_root` fixture; each test works under its own prefix, because the Azurite container
is shared by the session. Rows come from the recorded fixtures; revisions change a value in
memory.
"""

import json
import secrets
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from deltalake import DeltaTable

from gridcarbon.config import Settings
from gridcarbon.delta_io import read_rows
from gridcarbon.quarantine import check_quarantine_share, merge_quarantine
from gridcarbon.sources.eia.client import Page
from gridcarbon.sources.eia.parser import SilverRow, parse_chunk
from gridcarbon.sources.eia.writers import (
    merge_silver,
    open_quarantine,
    open_silver,
    quarantine_uri,
    silver_keys,
    silver_uri,
)
from gridcarbon.storage import delta_storage_options

pytestmark = pytest.mark.integration

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "eia"
FIRST_RUN = datetime(2026, 12, 9, 10, 0, 0, 123456, tzinfo=UTC)
SECOND_RUN = FIRST_RUN + timedelta(hours=1)
THIRD_RUN = FIRST_RUN + timedelta(hours=2)
TABLES = [
    pytest.param("region-data", "region_data_realised_p1", id="region_hourly"),
    pytest.param("fuel-type-data", "fuel_type_data_p1", id="fuel_type_hourly"),
    pytest.param("interchange-data", "interchange_data_p1", id="interchange_hourly"),
]


@pytest.fixture
def root(storage_root: str) -> str:
    return f"{storage_root}/{secrets.token_hex(8)}"


def silver_rows(
    name: str, route: str, index: int | None = None, value: str | None = ""
) -> list[SilverRow]:
    """Silver rows of a recorded page; with `index`, that record's `value` is replaced first."""
    body = json.loads((FIXTURES / f"{name}.json").read_bytes())
    if index is not None:
        body["response"]["data"][index]["value"] = value
    parsed = parse_chunk(route, [Page(0, json.dumps(body).encode())])
    assert parsed.quarantine == ()
    return list(parsed.silver)


def open_table(uri: str, settings: Settings) -> DeltaTable:
    return DeltaTable(uri, storage_options=delta_storage_options(uri, settings).get_secret_value())


def stored(
    root: str, route: str, settings: Settings
) -> dict[tuple[object, ...], dict[str, object]]:
    keys = silver_keys(route)
    rows = read_rows(open_table(silver_uri(root, route), settings))
    return {tuple(row[key] for key in keys): row for row in rows}


def key_of(row: SilverRow) -> tuple[object, ...]:
    return (*row.facets, row.period_start_utc)


def version(root: str, route: str, settings: Settings) -> int:
    return open_table(silver_uri(root, route), settings).version()


@pytest.mark.parametrize(("route", "name"), TABLES)
def test_insert_rerun_and_revision(root: str, settings: Settings, route: str, name: str) -> None:
    """AC-5, AC-6, AC-20: same window twice changes nothing; a revision changes one row."""
    rows = silver_rows(name, route)
    first = merge_silver(open_silver(root, route, settings), route, rows, "run-1", FIRST_RUN)
    after_first = stored(root, route, settings)
    commits = version(root, route, settings)

    rerun = merge_silver(open_silver(root, route, settings), route, rows, "run-2", SECOND_RUN)

    assert (first.inserted, first.updated) == (len(rows), 0)
    assert (rerun.inserted, rerun.updated) == (0, 0)
    assert stored(root, route, settings) == after_first
    assert version(root, route, settings) == commits == 1

    revised = silver_rows(name, route, 3, "123456.5")
    update = merge_silver(open_silver(root, route, settings), route, revised, "run-3", THIRD_RUN)

    assert (update.inserted, update.updated) == (0, 1)
    after = stored(root, route, settings)
    changed = key_of(rows[3])
    assert {k: v for k, v in after.items() if k != changed} == {
        k: v for k, v in after_first.items() if k != changed
    }
    row = after[changed]
    assert row["value"] == 123456.5
    assert row["revision_count"] == 1
    assert row["first_seen_at"] == FIRST_RUN
    assert row["last_updated_at"] == THIRD_RUN
    assert row["last_run_id"] == "run-3"
    assert version(root, route, settings) == commits + 1


def test_null_revisions_and_a_second_revision(root: str, settings: Settings) -> None:
    route, name = "fuel-type-data", "fuel_type_data_p1"
    original = silver_rows(name, route)
    merge_silver(open_silver(root, route, settings), route, original, "run-1", FIRST_RUN)
    key = key_of(original[0])

    nulled = silver_rows(name, route, 0, None)
    merge_silver(open_silver(root, route, settings), route, nulled, "run-2", SECOND_RUN)
    assert stored(root, route, settings)[key]["value"] is None
    assert stored(root, route, settings)[key]["revision_count"] == 1

    merge_silver(open_silver(root, route, settings), route, original, "run-3", THIRD_RUN)
    row = stored(root, route, settings)[key]
    assert (row["value"], row["revision_count"], row["first_seen_at"]) == (
        original[0].value,
        2,
        FIRST_RUN,
    )


def test_forecast_and_realised_rows_share_the_table_with_the_flag(
    root: str, settings: Settings
) -> None:
    route = "region-data"
    realised = silver_rows("region_data_realised_p1", route)
    forecast = silver_rows("region_data_forecast_p1", route)
    merge_silver(open_silver(root, route, settings), route, realised, "run-1", FIRST_RUN)
    merge_silver(open_silver(root, route, settings), route, forecast, "run-1", FIRST_RUN)

    table = stored(root, route, settings)

    assert len(table) == len(realised) + len(forecast)
    assert all(table[key_of(row)]["is_forecast"] is True for row in forecast)
    assert all(table[key_of(row)]["is_forecast"] is False for row in realised)


def test_valid_rows_reach_silver_when_one_record_is_quarantined(
    root: str, settings: Settings
) -> None:
    """AC-12, silver half: 1 invalid of 51 records is under the D-51 limit."""
    route = "fuel-type-data"
    body = json.loads((FIXTURES / "fuel_type_data_p1.json").read_bytes())
    body["response"]["data"][0]["value"] = 5  # a JSON number: invalid (D-50)
    parsed = parse_chunk(route, [Page(0, json.dumps(body).encode())])
    check_quarantine_share(route, parsed.rows_read, len(parsed.quarantine))

    merge_quarantine(open_quarantine(root, route, settings), parsed.quarantine, "run-1", FIRST_RUN)
    counts = merge_silver(
        open_silver(root, route, settings), route, list(parsed.silver), "run-1", FIRST_RUN
    )

    assert (counts.inserted, len(parsed.silver), len(parsed.quarantine)) == (50, 50, 1)
    assert len(stored(root, route, settings)) == 50
    assert len(read_rows(open_table(quarantine_uri(root, route), settings))) == 1
