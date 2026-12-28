"""`gridcarbon publish gold` end to end, on a local lake and on Azurite (specs/005, T9).

The silver lake comes from the recorded fixtures (`make_silver_lake.ingest_fixtures`); only the
CLI publishes. Revisions, removals and bad values are made on silver with delta-rs. The values
are the fixtures', so this says nothing about the sources, and Azurite nothing about ADLS.

FR-10 to FR-15; NFR-1 to NFR-4, NFR-6; AC-2, AC-13 to AC-19.
"""

import functools
import json
import logging
import secrets
import shutil
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
import structlog
from deltalake import DeltaTable, Schema, write_deltalake
from make_silver_lake import RUN_AT, ingest_fixtures, write_silver
from typer.testing import CliRunner, Result

from gridcarbon import cli
from gridcarbon.arrow import string_field, strings, table_from
from gridcarbon.config import Settings, load_settings
from gridcarbon.delta_io import read_rows
from gridcarbon.gold import publish
from gridcarbon.gold.schemas import GOLD_TABLES
from gridcarbon.ops import pipeline_runs_uri
from gridcarbon.storage import Layer, Source, delta_storage_options, table_uri

from .gold_support import gold_settings

pytestmark = pytest.mark.integration

runner = CliRunner()

HOUR = timedelta(hours=1)
EU_HOUR = datetime(2026, 12, 15, 23, tzinfo=UTC)
# Hours with a day-ahead price and nothing else: removing the price removes the zone-hour.
FIRST_PRICE_HOUR = datetime(2026, 12, 14, 23, tzinfo=UTC)
LAST_PRICE_HOUR = datetime(2026, 12, 16, 22, tzinfo=UTC)
ROWS = {
    "dim_zone": 5,
    "dim_energy_source": 19,
    "fct_generation_hourly": 3 * 8 + 3 * 8 + 24 * (14 + 11 + 18),
    "fct_zone_hourly": 2 * 3 + 3 * 48,
}

Row = dict[str, Any]
Key = tuple[Any, ...]
_ONE_COLUMN = Schema([string_field("energy_source")])


@pytest.fixture(autouse=True)
def restored_logging() -> Iterator[None]:
    """The CLI points the root logger at the runner's `stderr`, which is closed afterwards."""
    root = logging.getLogger()
    handlers, level = list(root.handlers), root.level
    yield
    logging.captureWarnings(False)
    root.handlers = handlers
    root.setLevel(level)
    structlog.reset_defaults()


@pytest.fixture
def work(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    """Keeps every dbt database, target and log that a publish would delete (AC-19)."""
    directory = tmp_path / "work"
    directory.mkdir()

    @contextmanager
    def kept(**_: object) -> Iterator[str]:
        run = directory / secrets.token_hex(4)
        run.mkdir()
        yield str(run)

    monkeypatch.setattr(publish, "TemporaryDirectory", kept)
    monkeypatch.setattr(
        cli, "publish_gold", functools.partial(publish.publish_gold, now=lambda: RUN_AT)
    )
    return directory


@pytest.fixture(params=["local", "az"])
def root(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> str:
    """An empty lake, configured through the environment only."""
    if request.param == "az":
        value = f"{request.getfixturevalue('azurite_root')}/{secrets.token_hex(8)}"
    else:
        value = str(tmp_path / "lake")
    monkeypatch.setenv("GRIDCARBON_STORAGE_URI", value)
    gold_settings(monkeypatch)
    return load_settings().require_storage_uri()


def delta(uri: str) -> DeltaTable:
    options = delta_storage_options(uri, load_settings()).get_secret_value()
    return DeltaTable(uri, storage_options=options)


def gold_uri(root: str, name: str) -> str:
    return table_uri(root, Layer.GOLD, None, name)


def gold(root: str, name: str) -> dict[Key, Row]:
    keys = next(table.keys for table in GOLD_TABLES if table.name == name)
    rows = read_rows(delta(gold_uri(root, name)))
    found: dict[Key, Row] = {tuple(row[key] for key in keys): row for row in rows}
    assert len(found) == len(rows)
    return found


def versions(root: str) -> dict[str, int]:
    return {table.name: delta(gold_uri(root, table.name)).version() for table in GOLD_TABLES}


def runs(root: str) -> list[Row]:
    return sorted(read_rows(delta(pipeline_runs_uri(root))), key=lambda row: row["started_at"])


def last_run(root: str, before: set[str]) -> Row:
    """The one row added since `before` (the run times are all `RUN_AT`)."""
    (row,) = [row for row in runs(root) if row["run_id"] not in before]
    return row


def ids(root: str) -> set[str]:
    return {row["run_id"] for row in runs(root)}


def invoke(*arguments: str) -> tuple[Result, list[dict[str, Any]]]:
    result = runner.invoke(cli.app, ["publish", "gold", *arguments])
    assert result.stdout == ""  # dbt prints nothing (NFR-4)
    lines = [json.loads(line) for line in result.stderr.splitlines()]
    assert lines
    for line in lines:
        assert line["run_id"] == lines[0]["run_id"]
        assert line["source"] == "gold"
    return result, lines


def silver(root: str, source: Source, dataset: str) -> DeltaTable:
    return delta(table_uri(root, Layer.SILVER, source, dataset))


def in_hour(instant: datetime) -> str:
    """A delta-rs predicate for the silver rows of one hour."""
    bounds = (
        f"arrow_cast({(moment - datetime(1970, 1, 1, tzinfo=UTC)) // timedelta(microseconds=1)}, "
        "'Timestamp(Microsecond, Some(\"UTC\"))')"
        for moment in (instant, instant + HOUR)
    )
    start, end = bounds
    return f"period_start_utc >= {start} AND period_start_utc < {end}"


def changed_keys(before: dict[Key, Row], after: dict[Key, Row]) -> set[Key]:
    return {key for key in before.keys() | after.keys() if before.get(key) != after.get(key)}


def test_publish_rerun_revision_window_and_refusals(
    request: pytest.FixtureRequest, root: str, work: Path
) -> None:
    settings: Settings = load_settings()
    ingest_fixtures(root, settings)

    # --- 1. the first publish ---
    first, lines = invoke()

    assert first.exit_code == 0, first.stderr
    assert {name: len(gold(root, name)) for name in ROWS} == ROWS
    (run,) = [row for row in runs(root) if row["source"] == "gold"]
    assert (run["command"], run["mode"], run["status"]) == ("publish gold", "regular", "succeeded")
    assert run["error_summary"] is None
    assert run["effective_start"] == datetime(2025, 1, 15, 18, tzinfo=UTC)
    assert run["effective_end"] == LAST_PRICE_HOUR + HOUR
    counts = json.loads(run["route_counts"])
    assert {name: counts[name]["inserted"] for name in ROWS} == ROWS
    assert all(counts[name]["deleted"] == 0 for name in ROWS)
    assert counts["fct_zone_hourly"]["null_hours"] == dict.fromkeys(
        ("CISO", "DE-LU", "ERCO", "ES", "FR"), 0
    )
    assert {row["last_run_id"] for row in gold(root, "fct_zone_hourly").values()} == {run["run_id"]}

    # --- 2. the same silver again: no commit on any gold table (NFR-1) ---
    unchanged = versions(root)
    snapshot = {name: gold(root, name) for name in ROWS}
    before = ids(root)
    again, _ = invoke()

    assert again.exit_code == 0, again.stderr
    assert versions(root) == unchanged
    assert {name: gold(root, name) for name in ROWS} == snapshot
    second = last_run(root, before)
    assert second["status"] == "succeeded"
    second_counts = json.loads(second["route_counts"])
    assert {(c["inserted"], c["updated"], c["deleted"]) for c in second_counts.values()} == {
        (0, 0, 0)
    }

    # --- 3. a revised load: one row of one table changes (AC-16) ---
    silver(root, Source.ENTSOE, "actual_load").update(
        updates={"value": "value + 4"}, predicate=f"zone = 'FR' AND {in_hour(EU_HOUR)}"
    )
    before = ids(root)
    revised, _ = invoke()

    assert revised.exit_code == 0, revised.stderr
    assert versions(root) == {**unchanged, "fct_zone_hourly": unchanged["fct_zone_hourly"] + 1}
    facts = gold(root, "fct_zone_hourly")
    assert changed_keys(snapshot["fct_zone_hourly"], facts) == {("FR", EU_HOUR)}
    old, new = snapshot["fct_zone_hourly"]["FR", EU_HOUR], facts["FR", EU_HOUR]
    assert new["demand_mwh"] == pytest.approx(old["demand_mwh"] + 4)
    assert new["last_run_id"] == last_run(root, before)["run_id"]

    # --- 4. a window: its row that the build lost is deleted, the others stay (AC-17) ---
    prices = silver(root, Source.ENTSOE, "day_ahead_price")
    for hour in (FIRST_PRICE_HOUR, LAST_PRICE_HOUR):
        prices.delete(f"zone = 'FR' AND {in_hour(hour)}")
    window = (
        "--start",
        FIRST_PRICE_HOUR.isoformat(),
        "--end",
        (FIRST_PRICE_HOUR + HOUR).isoformat(),
    )
    before = ids(root)
    windowed, lines = invoke(*window)

    assert windowed.exit_code == 0, windowed.stderr
    assert all(line["window_start"] == FIRST_PRICE_HOUR.isoformat() for line in lines)
    after_window = gold(root, "fct_zone_hourly")
    assert changed_keys(facts, after_window) == {("FR", FIRST_PRICE_HOUR)}
    assert ("FR", FIRST_PRICE_HOUR) not in after_window
    assert ("FR", LAST_PRICE_HOUR) in after_window  # outside: the build lost it too
    run = last_run(root, before)
    assert (run["mode"], run["requested_start"]) == ("backfill", FIRST_PRICE_HOUR)
    assert json.loads(run["route_counts"])["fct_zone_hourly"]["deleted"] == 1
    published = versions(root)
    again, _ = invoke(*window)
    assert again.exit_code == 0, again.stderr
    assert versions(root) == published

    # --- a series missing from one hour blanks the hour, and the run counts it (AC-6, FR-14) ---
    missing = datetime(2026, 12, 15, 10, tzinfo=UTC)
    silver(root, Source.ENTSOE, "generation_by_type").delete(
        f"zone = 'ES' AND psr_type = 'B04' AND {in_hour(missing)}"
    )
    before = ids(root)
    blanked, _ = invoke()

    assert blanked.exit_code == 0, blanked.stderr
    assert gold(root, "fct_zone_hourly")["ES", missing]["generation_mwh"] is None
    assert gold(root, "fct_generation_hourly")["ES", missing, "gas"]["generation_mwh"] is None
    null_hours = json.loads(last_run(root, before)["route_counts"])["fct_zone_hourly"]["null_hours"]
    assert null_hours == {"CISO": 0, "DE-LU": 0, "ERCO": 0, "ES": 1, "FR": 0}
    # The full publish also deleted the other price hour the build had lost.
    assert ("FR", LAST_PRICE_HOUR) not in gold(root, "fct_zone_hourly")
    published = versions(root)

    # --- 5. a failing dbt test: nothing published, the run is failed (AC-13) ---
    load = silver(root, Source.ENTSOE, "actual_load")
    fr_hour = f"zone = 'FR' AND {in_hour(EU_HOUR)}"
    load.update(updates={"value": "value - 1000000"}, predicate=fr_hour)
    before = ids(root)
    failed, lines = invoke()

    assert failed.exit_code == 1
    assert versions(root) == published
    run = last_run(root, before)
    assert run["status"] == "failed"
    assert run["error_summary"].startswith("run failed: DbtBuildError; failed nodes: test.")
    assert "accepted_range_fct_zone_hourly_demand_mwh" in run["error_summary"]
    assert lines[-1]["event"] == "publish gold failed"
    assert lines[-1]["error_type"] == "DbtBuildError"
    silver(root, Source.ENTSOE, "actual_load").update(
        updates={"value": "value + 1000000"}, predicate=fr_hour
    )

    # --- 6. an unmapped code is named (AC-2) ---
    silver(root, Source.ENTSOE, "generation_by_type").update(
        updates={"psr_type": "'B99'"}, predicate="zone = 'ES' AND psr_type = 'B04'"
    )
    unmapped, lines = invoke()

    assert unmapped.exit_code == 1
    assert "unmapped entsoe code: B99" in lines[-1]["error"]
    assert versions(root) == published
    silver(root, Source.ENTSOE, "generation_by_type").update(
        updates={"psr_type": "'B04'"}, predicate="psr_type = 'B99'"
    )

    # --- 7. a gold table with another schema: no table is written (AC-14) ---
    other = gold_uri(root, "dim_energy_source")
    write_deltalake(
        delta(other),
        table_from(_ONE_COLUMN, [strings(["gas"])]),
        mode="overwrite",
        schema_mode="overwrite",
    )
    published = versions(root)
    before = ids(root)
    silver(root, Source.ENTSOE, "actual_load").update(  # a change that must not be written
        updates={"value": "value + 4"}, predicate=fr_hour
    )
    mismatch, lines = invoke()

    assert mismatch.exit_code == 1
    assert lines[-1]["error_type"] == "TableMismatchError"
    assert versions(root) == published
    assert last_run(root, before)["error_summary"] == "run failed: TableMismatchError"

    # --- every run has one row, and the key is in nothing the runs left (NFR-3, AC-19) ---
    gold_runs = [row for row in runs(root) if row["source"] == "gold"]
    assert [row["status"] for row in gold_runs].count("failed") == 3
    assert len(gold_runs) == 9
    written = [path for path in work.rglob("*") if path.is_file()]
    assert {"gold.duckdb", "dbt.log", "manifest.json"} <= {path.name for path in written}
    if not root.startswith("az://"):
        return
    key = delta_storage_options(root, settings).get_secret_value()["account_key"]
    assert [path.name for path in written if key.encode() in path.read_bytes()] == []
    for invocation in (first, again, revised, windowed, blanked, failed, unmapped, mismatch):
        assert key not in invocation.stderr
    assert key not in repr(runs(root))
    # The CLI's handler writes to a closed stream; the SDK logs every download.
    logging.getLogger().handlers.clear()
    container, _, prefix = root.removeprefix("az://").partition("/")
    blobs = request.getfixturevalue("azurite_client").get_container_client(container)
    names = [blob.name for blob in blobs.list_blobs(name_starts_with=prefix)]
    assert any("/gold/fct_zone_hourly/_delta_log/" in name for name in names)
    assert [n for n in names if key.encode() in blobs.download_blob(n).readall()] == []


def test_a_missing_silver_table_is_named(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, work: Path
) -> None:
    lake = tmp_path / "lake"
    monkeypatch.setenv("GRIDCARBON_STORAGE_URI", str(lake))
    settings = gold_settings(monkeypatch)
    root = settings.require_storage_uri()
    write_silver(root, settings)
    shutil.rmtree(lake / "silver" / "openmeteo")

    result, lines = invoke()

    assert result.exit_code == 1
    assert lines[-1]["error"] == "missing silver tables: openmeteo/weather_hourly"
    (run,) = runs(root)
    assert (run["status"], run["error_summary"]) == (
        "failed",
        "run failed: MissingSilverTableError",
    )
    assert not (lake / "gold").exists()
    assert list(work.iterdir()) == []  # dbt never ran
