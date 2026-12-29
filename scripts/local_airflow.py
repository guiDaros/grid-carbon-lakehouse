"""Local Airflow on Azurite: `up`, `down`, `demo` and `clean` (specs/006, D-37 to D-39, D-45).

`make up` / `down` / `demo` / `clean` call this; without make:

    uv run python scripts/local_airflow.py up|down|demo|clean

Docker Compose always gets an empty env file, so it never reads `.env`: the source keys reach
the container from this shell only. Nothing here reads, prints or passes a key.
"""

import argparse
import json
import os
import subprocess
import sys
import time
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Final

ROOT: Final = Path(__file__).resolve().parents[1]
DAG_ID: Final = "gridcarbon_hourly"
BACKFILL: Final = timedelta(hours=72)
SOURCES: Final = ("eia", "entsoe", "openmeteo")
KEYS: Final = ("EIA_API_KEY", "ENTSOE_API_TOKEN")
# `gridcarbon ops check-freshness`: something is stale (specs/006, D-7).
EXIT_NOT_FRESH: Final = 4
# Above the task's own 50 minute timeout.
RUN_TIMEOUT: Final = timedelta(minutes=55)
_POLL_SECONDS: Final = 10
_ACTIVE: Final = frozenset({"queued", "running"})


class DemoError(RuntimeError):
    """The demo cannot go on. The message is built here: no key, no output of a command."""


def compose_command(*arguments: str) -> list[str]:
    # `os.devnull` is /dev/null, or nul on Windows.
    return ["docker", "compose", "--env-file", os.devnull, *arguments]


def compose(
    *arguments: str, env: Mapping[str, str] | None = None, capture: bool = False
) -> subprocess.CompletedProcess[str]:
    """Run one `docker compose` command from the repository root. Its output is inherited."""
    return subprocess.run(  # noqa: S603 - fixed program, arguments built in this file
        compose_command(*arguments),
        cwd=ROOT,
        env=None if env is None else {**os.environ, **env},
        stdout=subprocess.PIPE if capture else None,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
    )


def in_container(*command: str, capture: bool = False) -> subprocess.CompletedProcess[str]:
    return compose("exec", "-T", "airflow", *command, capture=capture)


def json_list(output: str) -> list[dict[str, str]]:
    """The JSON list an `airflow ... -o json` command printed, after any warning lines."""
    decoder = json.JSONDecoder()
    for start, line in _line_starts(output):
        if line.startswith("["):
            try:
                value, _ = decoder.raw_decode(output, start)
            except json.JSONDecodeError:
                continue
            if isinstance(value, list) and all(isinstance(item, dict) for item in value):
                return value
    raise DemoError("an airflow command printed no JSON list")


def _line_starts(text: str) -> list[tuple[int, str]]:
    starts, position = [], 0
    for line in text.splitlines(keepends=True):
        starts.append((position, line))
        position += len(line)
    return starts


def backfill_window(now: datetime) -> tuple[str, str]:
    """The `BACKFILL` up to the current hour, as `--start` / `--end` values."""
    end = now.astimezone(UTC).replace(minute=0, second=0, microsecond=0)
    start = end - BACKFILL
    return f"{start:%Y-%m-%dT%H:%MZ}", f"{end:%Y-%m-%dT%H:%MZ}"


def verdict(run_state: str, task_state: str) -> str | None:
    """Why the triggered run does not count as a run that worked, or `None`."""
    if task_state == "skipped":
        return "the task was skipped: another command held the run lock"
    if (run_state, task_state) != ("success", "success"):
        return f"the run ended {run_state}, its task {task_state}"
    return None


def up(env: Mapping[str, str] | None = None) -> None:
    missing = [name for name in KEYS if not os.environ.get(name)]
    if missing:
        print(f"note: {', '.join(missing)} not set in this shell; those ingests will fail")
    if compose("up", "-d", "--build", "--wait", "azurite", "airflow", env=env).returncode:
        raise DemoError("docker compose up failed")
    print("Airflow: http://localhost:8080 (local only, no login)")


def down() -> None:
    if compose("down").returncode:
        raise DemoError("docker compose down failed")


def clean() -> None:
    """`down`, and remove the volumes: the lake is gone."""
    if compose("down", "--volumes").returncode:
        raise DemoError("docker compose down --volumes failed")


def demo() -> int:
    missing = [name for name in KEYS if not os.environ.get(name)]
    if missing:
        raise DemoError(f"set {', '.join(missing)} in this shell (.env is not read)")
    # The demo sends no alerts, whatever the shell holds.
    up(env={"GRIDCARBON_ALERT_WEBHOOK_URL": ""})
    _wait_for_dag()
    _airflow("dags", "pause", DAG_ID)

    start, end = backfill_window(datetime.now(UTC))
    print(f"\n== backfill [{start}, {end})", flush=True)
    for source in SOURCES:
        command = ("ingest", source, "--start", start, "--end", end)
        if in_container("/opt/gridcarbon/bin/gridcarbon", *command).returncode:
            raise DemoError(f"the backfill of {source} failed: see its log above")

    run_id = f"demo__{datetime.now(UTC):%Y%m%dT%H%M%SZ}"
    print(f"\n== trigger {DAG_ID}, run {run_id}", flush=True)
    _airflow("dags", "trigger", DAG_ID, "--run-id", run_id)
    _airflow("dags", "unpause", DAG_ID)
    try:
        run_state = _wait_for_runs(run_id)
    finally:
        # Paused again, so that the demo leaves no hourly calls to the sources behind.
        _airflow("dags", "pause", DAG_ID)
    states = _airflow("tasks", "states-for-dag-run", DAG_ID, run_id, "-o", "json")
    task_state = next(
        (row["state"] for row in json_list(states) if row["task_id"] == "run_hourly"), "missing"
    )
    print(f"DAG run {run_state}, task {task_state}")

    print("\n== check-freshness", flush=True)
    freshness = in_container("/opt/gridcarbon/bin/gridcarbon", "ops", "check-freshness")
    print(f"check-freshness exit code {freshness.returncode}")

    print("\n== lake", flush=True)
    report = in_container(
        "/opt/gridcarbon/bin/python", "/opt/gridcarbon-project/lake_report.py"
    ).returncode

    problem = verdict(run_state, task_state)
    if problem is None and freshness.returncode not in (0, EXIT_NOT_FRESH):
        problem = "check-freshness failed"
    if problem is None and report:
        problem = "the lake report failed"
    if problem is not None:
        print(f"\ndemo FAILED: {problem}")
        return 1
    stale = " Some series are not fresh." if freshness.returncode == EXIT_NOT_FRESH else ""
    print(f"\ndemo OK.{stale} The DAG is paused; unpause it in the UI to run it hourly.")
    return 0


def _airflow(*arguments: str) -> str:
    result = in_container("airflow", *arguments, capture=True)
    if result.returncode:
        print(result.stdout)
        raise DemoError(f"`airflow {' '.join(arguments[:2])}` failed")
    return result.stdout


def _wait_for_dag() -> None:
    deadline = time.monotonic() + 180
    while time.monotonic() < deadline:
        listed = json_list(_airflow("dags", "list", "-o", "json"))
        if any(row.get("dag_id") == DAG_ID for row in listed):
            return
        time.sleep(_POLL_SECONDS)
    raise DemoError(f"Airflow did not load {DAG_ID}; see `airflow dags list-import-errors`")


def _wait_for_runs(run_id: str) -> str:
    """Wait until the triggered run, and any the scheduler added, has ended; return its state."""
    deadline = time.monotonic() + RUN_TIMEOUT.total_seconds()
    while time.monotonic() < deadline:
        runs = json_list(_airflow("dags", "list-runs", DAG_ID, "-o", "json"))
        states = {row["run_id"]: row["state"] for row in runs}
        if states.get(run_id) not in (None, *_ACTIVE) and not _ACTIVE & set(states.values()):
            for other in sorted(set(states) - {run_id}):
                print(f"other run: {other} {states[other]}")
            return states[run_id]
        time.sleep(_POLL_SECONDS)
    raise DemoError(f"the run did not end within {RUN_TIMEOUT}")


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Local Airflow on Azurite.")
    parser.add_argument("command", choices=("up", "down", "demo", "clean"))
    command = parser.parse_args(argv).command
    try:
        if command == "demo":
            return demo()
        {"up": up, "down": down, "clean": clean}[command]()
    except DemoError as error:
        print(f"{command} failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
