"""`scripts/local_airflow.py`: what needs no Docker (specs/006, D-38, D-39)."""

import os
import re
import subprocess
from datetime import UTC, datetime, timedelta, timezone

import pytest

import local_airflow


def test_compose_is_always_given_an_empty_env_file() -> None:
    assert local_airflow.compose_command("down") == [
        "docker",
        "compose",
        "--env-file",
        os.devnull,
        "down",
    ]


def test_the_backfill_window_is_the_72_hours_up_to_the_current_hour() -> None:
    now = datetime(2026, 12, 28, 14, 59, 30, tzinfo=timezone(timedelta(hours=-3)))

    assert local_airflow.backfill_window(now) == ("2026-12-25T17:00Z", "2026-12-28T17:00Z")


@pytest.mark.parametrize(
    "noise", ["", "[2026-12-28T00:00:00Z] {x.py:1} WARNING - careful\n", "Warning: [x]\n"]
)
def test_the_json_of_an_airflow_command_is_found_after_warnings(noise: str) -> None:
    output = f'{noise}[{{"run_id": "a", "state": "success"}}]\n'

    assert local_airflow.json_list(output) == [{"run_id": "a", "state": "success"}]


def test_output_without_json_is_an_error() -> None:
    with pytest.raises(local_airflow.DemoError):
        local_airflow.json_list("No data found\n")


@pytest.mark.parametrize(
    ("run_state", "task_state", "fails"),
    [
        ("success", "success", False),
        ("failed", "failed", True),
        ("success", "skipped", True),  # Airflow calls a run with a skipped task a success
        ("success", "missing", True),
    ],
)
def test_only_a_task_that_ran_and_succeeded_passes(
    run_state: str, task_state: str, fails: bool
) -> None:
    assert (local_airflow.verdict(run_state, task_state) is not None) == fails


def test_the_demo_refuses_to_start_without_the_keys(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def refuse(*args: object, **kwargs: object) -> None:
        raise AssertionError("docker was called")

    monkeypatch.setattr(subprocess, "run", refuse)
    monkeypatch.setenv("EIA_API_KEY", "FAKEKEY0123456789abcdef")
    monkeypatch.delenv("ENTSOE_API_TOKEN", raising=False)

    assert local_airflow.main(["demo"]) == 1
    assert "ENTSOE_API_TOKEN" in capsys.readouterr().err


def test_the_demo_clears_the_webhook_for_the_containers(monkeypatch: pytest.MonkeyPatch) -> None:
    started: list[object] = []

    def record(env: object = None) -> None:
        started.append(env)
        raise local_airflow.DemoError("stop here")

    monkeypatch.setattr(local_airflow, "up", record)
    for name in local_airflow.KEYS:
        monkeypatch.setenv(name, "FAKEKEY0123456789abcdef")
    monkeypatch.setenv("GRIDCARBON_ALERT_WEBHOOK_URL", "https://example.invalid/token")

    assert local_airflow.main(["demo"]) == 1
    assert started == [{"GRIDCARBON_ALERT_WEBHOOK_URL": ""}]


@pytest.mark.parametrize(("command", "arguments"), [("down", []), ("clean", ["--volumes"])])
def test_only_clean_removes_the_volumes(
    monkeypatch: pytest.MonkeyPatch, command: str, arguments: list[str]
) -> None:
    run: list[list[str]] = []

    def record(args: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        run.append(args)
        return subprocess.CompletedProcess(args, 0)

    monkeypatch.setattr(subprocess, "run", record)

    assert local_airflow.main([command]) == 0
    assert run == [local_airflow.compose_command("down", *arguments)]


def test_the_image_installs_the_extensions_the_lake_needs() -> None:
    root = local_airflow.ROOT
    storage = (root / "src/gridcarbon/storage.py").read_text(encoding="utf-8")
    dockerfile = (root / "docker/airflow/Dockerfile").read_text(encoding="utf-8")

    needed = set(re.findall(r"INSTALL (\w+);", storage))

    assert needed
    # `icu` too: gold.publish's `connect(config={"TimeZone": ...})` autoloads it.
    assert needed | {"icu"} == set(re.findall(r"execute\('INSTALL (\w+)'\)", dockerfile))


def test_the_backfill_window_is_in_utc() -> None:
    _, end = local_airflow.backfill_window(datetime(2026, 1, 1, 0, 30, tzinfo=UTC))

    assert end == "2026-01-01T00:00Z"
