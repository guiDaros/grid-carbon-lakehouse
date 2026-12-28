"""`gridcarbon publish gold`: arguments, exit codes and what it prints (specs/005, T8).

FR-13, FR-14, FR-15; AC-18. The publish itself is tested in `test_gold_e2e.py` (integration):
here dbt never runs.
"""

import json
from pathlib import Path
from typing import Any

import pytest
from deltalake import DeltaTable
from typer.testing import CliRunner, Result

from gridcarbon import cli
from gridcarbon.delta_io import read_rows
from gridcarbon.ops import pipeline_runs_uri

runner = CliRunner()
WINDOW = ["--start", "2026-12-15T00:00Z", "--end", "2026-12-16T00:00Z"]
MISSING = (
    "missing silver tables: eia/region_hourly, eia/fuel_type_hourly, entsoe/actual_load, "
    "entsoe/generation_by_type, entsoe/day_ahead_price, openmeteo/weather_hourly"
)


@pytest.fixture
def lake(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> str:
    monkeypatch.setenv("GRIDCARBON_STORAGE_URI", str(tmp_path / "lake"))
    return (tmp_path / "lake").as_uri()


def log_lines(result: Result) -> list[dict[str, Any]]:
    assert result.stdout == ""
    return [json.loads(line) for line in result.stderr.splitlines()]


def recorded(root: str) -> list[dict[str, object]]:
    return read_rows(DeltaTable(pipeline_runs_uri(root)))


def test_help_names_the_window_options() -> None:
    env = {"NO_COLOR": "1", "TERM": "dumb", "COLUMNS": "120"}
    result = runner.invoke(cli.app, ["publish", "gold", "--help"], env=env)

    assert result.exit_code == 0
    assert "--start" in result.output
    assert "--end" in result.output


def test_a_missing_silver_table_fails_the_run_and_is_named(lake: str) -> None:
    result = runner.invoke(cli.app, ["publish", "gold", *WINDOW])

    assert result.exit_code == 1
    lines = log_lines(result)
    assert lines[-1]["event"] == "publish gold failed"
    assert lines[-1]["error"] == MISSING
    for line in lines:
        assert line["source"] == "gold"
        assert line["window_start"] == "2026-12-15T00:00:00+00:00"
        assert line["window_end"] == "2026-12-16T00:00:00+00:00"
    (row,) = recorded(lake)
    assert (row["source"], row["command"], row["mode"], row["status"]) == (
        "gold",
        "publish gold",
        "backfill",
        "failed",
    )
    assert row["error_summary"] == "run failed: MissingSilverTableError"
    assert row["route_counts"] == "{}"


@pytest.mark.parametrize(
    ("arguments", "error_type"),
    [
        (["--start", "2026-12-15T00:00Z"], "WindowError"),
        (["--start", "2026-12-15T00:30Z", "--end", "2026-12-16T00:00Z"], "MisalignedBoundError"),
        (["--start", "2026-12-15T00:00", "--end", "2026-12-16T00:00Z"], "WindowError"),
    ],
    ids=["start alone", "not on an hour", "no offset"],
)
def test_a_bad_window_exits_one(lake: str, arguments: list[str], error_type: str) -> None:
    result = runner.invoke(cli.app, ["publish", "gold", *arguments])

    assert result.exit_code == 1
    assert log_lines(result)[-1]["error_type"] == error_type


def test_no_storage_uri_exits_one() -> None:
    result = runner.invoke(cli.app, ["publish", "gold"])

    assert result.exit_code == 1
    assert "GRIDCARBON_STORAGE_URI" in log_lines(result)[-1]["error"]


def test_an_unknown_option_is_a_usage_error(lake: str) -> None:
    assert runner.invoke(cli.app, ["publish", "gold", "--zone", "ES"]).exit_code == 2


@pytest.mark.parametrize(
    ("raised", "exit_code"), [(KeyboardInterrupt(), 130), (RuntimeError("private text"), 1)]
)
def test_an_interrupt_and_an_unknown_error(
    monkeypatch: pytest.MonkeyPatch, lake: str, raised: BaseException, exit_code: int
) -> None:
    def fail(*args: object, **kwargs: object) -> None:
        raise raised

    monkeypatch.setattr(cli, "publish_gold", fail)

    result = runner.invoke(cli.app, ["publish", "gold"])

    assert result.exit_code == exit_code
    assert "private text" not in result.stderr
