"""Open-Meteo bronze, silver and quarantine writers (specs/004, T6a, T6b, AC-8, AC-14, AC-15)."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from openmeteo_ingest_support import fixture_bytes, rows, version

from gridcarbon.config import Settings, load_settings
from gridcarbon.sources.openmeteo.config import VARIABLE_NAMES, ZONES
from gridcarbon.sources.openmeteo.parser import parse_chunk
from gridcarbon.sources.openmeteo.writers import (
    UNIT_COLUMNS,
    append_bronze,
    bronze_uri,
    merge_silver,
    open_bronze,
    open_silver,
    silver_uri,
)
from gridcarbon.windows import TimeWindow

FR = ZONES[3]
WINDOW = TimeWindow(datetime(2026, 12, 18, 12, tzinfo=UTC), datetime(2026, 12, 23, 12, tzinfo=UTC))
RUN_AT = datetime(2026, 12, 21, 12, 10, tzinfo=UTC)
LATER = RUN_AT + timedelta(hours=1)


@pytest.fixture
def root(tmp_path: Path) -> str:
    return (tmp_path / "lake").as_uri()


@pytest.fixture
def settings() -> Settings:
    return load_settings()


def test_bronze_holds_the_recorded_bytes_and_appends(root: str, settings: Settings) -> None:
    body = fixture_bytes("forecast", "FR")

    for _ in range(2):
        written = append_bronze(
            open_bronze(root, settings), "run", FR, WINDOW, body, None, WINDOW, RUN_AT
        )
        assert written == 1

    first, second = rows(bronze_uri(root))
    assert first["payload"].encode("utf-8") == body
    assert (first["source"], first["route"], first["page_offset"]) == (
        "openmeteo",
        "weather_hourly",
        0,
    )
    assert first["requested_start"] is None
    assert '["latitude","47.90"]' in first["params"]
    assert second["payload_hash"] == first["payload_hash"]


def test_silver_is_typed_with_units_and_an_identical_merge_adds_no_commit(
    root: str, settings: Settings
) -> None:
    parsed = parse_chunk(FR, WINDOW, fixture_bytes("forecast", "FR")).silver

    first = merge_silver(open_silver(root, settings), parsed, "one", RUN_AT)
    committed = version(silver_uri(root))
    second = merge_silver(open_silver(root, settings), parsed, "two", LATER)

    assert (first.inserted, second.inserted, second.updated) == (len(parsed), 0, 0)
    assert version(silver_uri(root)) == committed
    stored = rows(silver_uri(root))
    assert len(stored) == 120
    row = min(stored, key=lambda r: r["period_start_utc"])
    assert row["period_start_utc"] == WINDOW.start
    assert tuple(row[name] for name in VARIABLE_NAMES) == parsed[0].values
    assert tuple(row[name] for name in UNIT_COLUMNS) == ("°C", "m/s", "m/s", "W/m²", "%")
    assert (row["revision_count"], row["last_run_id"]) == (0, "one")


def test_a_changed_value_revises_one_row(root: str, settings: Settings) -> None:
    body = fixture_bytes("forecast", "FR")
    parsed = parse_chunk(FR, WINDOW, body).silver
    merge_silver(open_silver(root, settings), parsed, "one", RUN_AT)
    before = {r["period_start_utc"]: r for r in rows(silver_uri(root))}
    changed = body.replace(b'"temperature_2m":[', b'"temperature_2m":[33.3,', 1)
    # Drop the last temperature, so that the array keeps its length: every hour shifts by one.
    head, rest = changed.split(b'"temperature_2m":[', 1)
    values, tail = rest.split(b"]", 1)
    items = values.split(b",")
    changed = head + b'"temperature_2m":[' + b",".join([items[0], *items[2:]]) + b"]" + tail
    revised = parse_chunk(FR, WINDOW, changed).silver

    merged = merge_silver(open_silver(root, settings), revised, "two", LATER)

    after = {r["period_start_utc"]: r for r in rows(silver_uri(root))}
    assert merged.inserted == 0
    assert after.keys() == before.keys()
    old, new = before[WINDOW.start], after[WINDOW.start]
    assert new["temperature_2m"] == 33.3
    assert new["revision_count"] == 1
    assert new["first_seen_at"] == old["first_seen_at"] == RUN_AT
    assert (new["last_updated_at"], new["last_run_id"]) == (LATER, "two")


def test_an_empty_merge_writes_nothing(root: str, settings: Settings) -> None:
    table = open_silver(root, settings)

    assert merge_silver(table, [], "run", RUN_AT).source_rows == 0
    assert version(silver_uri(root)) == 0
