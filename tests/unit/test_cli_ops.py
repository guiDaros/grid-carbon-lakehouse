"""`run hourly`, `ops ...` and the lock on every writing command (specs/006, AC-1, AC-8, AC-14)."""

import json
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner, Result

from gridcarbon import cli, freshness
from gridcarbon.config import load_settings
from gridcarbon.lock import run_lock

runner = CliRunner()
SECRET = "FAKEKEY0123456789abcdef"  # noqa: S105
LOCKED_COMMANDS = [
    ["ingest", "eia"],
    ["ingest", "entsoe"],
    ["ingest", "openmeteo"],
    ["publish", "gold"],
    ["run", "hourly"],
    ["ops", "reap-stale-runs"],
]


@pytest.fixture(autouse=True)
def lake(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> str:
    monkeypatch.setenv("GRIDCARBON_STORAGE_URI", str(tmp_path / "lake"))
    monkeypatch.setenv("EIA_API_KEY", SECRET)
    monkeypatch.setenv("ENTSOE_API_TOKEN", SECRET)
    return (tmp_path / "lake").as_uri()


def log_lines(result: Result) -> list[dict[str, Any]]:
    return [json.loads(line) for line in result.stderr.splitlines()]


@pytest.mark.parametrize("command", LOCKED_COMMANDS, ids=" ".join)
def test_a_held_lock_exits_three_and_writes_nothing(
    lake: str, tmp_path: Path, command: list[str]
) -> None:
    with run_lock(lake, load_settings()):
        result = runner.invoke(cli.app, command)

    assert result.exit_code == 3
    # Without a webhook URL, a refused `run hourly` also warns that alerting is skipped.
    (line,) = [line for line in log_lines(result) if "alerting" not in line["event"]]
    assert line["event"].endswith("not started")
    assert "holds the run lock" in line["error"]
    assert [path.name for path in (tmp_path / "lake").rglob("*") if path.is_file()] == ["run.lock"]
    assert SECRET not in result.stderr


def test_the_lock_is_free_after_a_failed_command() -> None:
    for _ in range(2):
        assert runner.invoke(cli.app, ["publish", "gold"]).exit_code == 1


def test_run_hourly_exits_one_when_a_step_fails() -> None:
    # An empty lake: no ingest can plan, so no request is made.
    result = runner.invoke(cli.app, ["run", "hourly"])

    assert result.exit_code == 1
    assert result.stdout == ""
    assert log_lines(result)[-1]["event"] == "run hourly failed"
    assert SECRET not in result.stderr


def test_reap_stale_runs_on_an_empty_lake() -> None:
    result = runner.invoke(cli.app, ["ops", "reap-stale-runs", "--older-than-minutes", "0"])

    assert result.exit_code == 0
    assert log_lines(result)[-1]["abandoned"] == 0


def test_a_negative_threshold_is_a_usage_error() -> None:
    result = runner.invoke(cli.app, ["ops", "reap-stale-runs", "--older-than-minutes", "-1"])
    assert result.exit_code == 2


def test_check_freshness_prints_json_and_exits_four_when_not_fresh(lake: str) -> None:
    with run_lock(lake, load_settings()):  # it takes no lock
        result = runner.invoke(cli.app, ["ops", "check-freshness"])

    assert result.exit_code == 4
    assert json.loads(result.stdout)["not_fresh"] == 20
    assert log_lines(result)[-1]["event"] == "freshness checked"


def test_check_freshness_exits_zero_when_all_fresh(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(freshness, "check_freshness", lambda *args, **kwargs: [])

    result = runner.invoke(cli.app, ["ops", "check-freshness"])

    assert result.exit_code == 0
    assert json.loads(result.stdout)["not_fresh"] == 0


def test_check_freshness_exits_one_on_an_error_without_its_text(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fail(*args: object, **kwargs: object) -> None:
        raise RuntimeError(SECRET)

    monkeypatch.setattr(freshness, "check_freshness", fail)

    result = runner.invoke(cli.app, ["ops", "check-freshness"])

    assert result.exit_code == 1
    assert SECRET not in result.stderr
