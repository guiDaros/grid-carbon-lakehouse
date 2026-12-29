"""`run_hourly`: order, independence of the steps and what it records (specs/006, AC-5 to AC-8).

No network: the steps are replaced, or run on an empty lake, where every ingest fails while
planning, before any request.
"""

import io
import json
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from deltalake import DeltaTable

from gridcarbon.config import Settings, load_settings
from gridcarbon.coverage import Mode
from gridcarbon.delta_io import read_rows
from gridcarbon.gold import publish as gold
from gridcarbon.hourly import HourlyRunError, run_hourly
from gridcarbon.lock import LockLostError, RunLock
from gridcarbon.logging import configure_logging
from gridcarbon.ops import PipelineRun, RunStatus, pipeline_runs_uri, record_run
from gridcarbon.sources.eia import ingest as eia
from gridcarbon.sources.entsoe import ingest as entsoe
from gridcarbon.sources.openmeteo import ingest as openmeteo

ORDER = ["ingest eia", "ingest entsoe", "ingest openmeteo", "publish gold"]
SECRET = "FAKEKEY0123456789abcdef"  # noqa: S105


@pytest.fixture
def settings(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Settings:
    monkeypatch.setenv("GRIDCARBON_STORAGE_URI", str(tmp_path / "lake"))
    monkeypatch.setenv("EIA_API_KEY", SECRET)
    monkeypatch.setenv("ENTSOE_API_TOKEN", SECRET)
    return load_settings()


@pytest.fixture
def root(settings: Settings) -> str:
    return settings.require_storage_uri()


class Steps:
    """Replaces the four step functions; `failing` maps a command to what it raises."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.called: list[tuple[str, dict[str, Any]]] = []
        self.failing: dict[str, BaseException] = {}
        self.during: dict[str, Callable[[], None]] = {}
        for module, name in (
            (eia, "run_ingest"),
            (entsoe, "run_ingest"),
            (openmeteo, "run_ingest"),
            (gold, "publish_gold"),
        ):
            monkeypatch.setattr(module, name, self._step(module.COMMAND))

    def _step(self, command: str) -> Callable[..., None]:
        def step(*_args: object, **kwargs: object) -> None:
            self.called.append((command, kwargs))
            self.during.get(command, lambda: None)()
            if command in self.failing:
                raise self.failing[command]

        return step

    @property
    def order(self) -> list[str]:
        return [command for command, _ in self.called]


@pytest.fixture
def steps(monkeypatch: pytest.MonkeyPatch) -> Steps:
    return Steps(monkeypatch)


def rows(root: str) -> list[dict[str, object]]:
    return read_rows(DeltaTable(pipeline_runs_uri(root)))


def run(root: str, settings: Settings, lock: RunLock | None = None) -> None:
    run_hourly(root, settings, run_id="hourly-1", lock=lock or RunLock())


def test_every_step_runs_in_order_as_a_regular_run_linked_to_the_parent(
    root: str, settings: Settings, steps: Steps
) -> None:
    run(root, settings)

    assert steps.order == ORDER
    assert {kwargs["requested"] for _, kwargs in steps.called} == {None}
    assert {kwargs["parent_run_id"] for _, kwargs in steps.called} == {"hourly-1"}
    assert len({kwargs["run_id"] for _, kwargs in steps.called} | {"hourly-1"}) == 5
    (own,) = rows(root)
    assert (own["run_id"], own["source"], own["command"], own["status"]) == (
        "hourly-1",
        "hourly",
        "run hourly",
        "succeeded",
    )


@pytest.mark.parametrize("failing", ORDER)
def test_a_failing_step_does_not_stop_the_others_and_fails_the_run(
    root: str, settings: Settings, steps: Steps, failing: str
) -> None:
    steps.failing[failing] = RuntimeError("boom")

    with pytest.raises(HourlyRunError) as raised:
        run(root, settings)

    assert steps.order == ORDER
    assert raised.value.failed == (failing,)
    (own,) = rows(root)
    assert own["status"] == "failed"
    assert own["error_summary"] == f"run failed: HourlyRunError; failed steps: {failing}"


def test_a_panic_like_error_is_a_failed_step(root: str, settings: Settings, steps: Steps) -> None:
    class Panic(BaseException):
        pass

    steps.failing["ingest eia"] = Panic()
    with pytest.raises(HourlyRunError):
        run(root, settings)
    assert steps.order == ORDER


def test_an_interrupt_stops_the_run(root: str, settings: Settings, steps: Steps) -> None:
    steps.failing["ingest entsoe"] = KeyboardInterrupt()

    with pytest.raises(KeyboardInterrupt):
        run(root, settings)

    assert steps.order == ORDER[:2]
    assert rows(root)[0]["status"] == "failed"


def test_no_step_starts_after_the_lock_is_lost(root: str, settings: Settings, steps: Steps) -> None:
    lock = RunLock()
    steps.during["ingest eia"] = lock.mark_lost

    with pytest.raises(LockLostError):
        run(root, settings, lock)

    assert steps.order == ["ingest eia"]
    assert rows(root)[0]["status"] == "failed"


def test_stale_runs_are_reaped_before_the_first_step(
    root: str, settings: Settings, steps: Steps
) -> None:
    record_run(
        root,
        settings,
        PipelineRun(
            run_id="killed",
            source="eia",
            command="ingest eia",
            mode=Mode.REGULAR,
            status=RunStatus.RUNNING,
            started_at=datetime.now(UTC) - timedelta(days=1),
        ),
    )
    seen: list[object] = []
    steps.during["ingest eia"] = lambda: seen.extend(
        row["status"] for row in rows(root) if row["run_id"] == "killed"
    )

    run(root, settings)

    assert seen == ["abandoned"]


def test_real_steps_leave_one_linked_row_each(root: str, settings: Settings) -> None:
    with pytest.raises(HourlyRunError) as raised:
        run(root, settings)

    assert list(raised.value.failed) == ORDER
    stored = rows(root)
    assert sorted(str(row["command"]) for row in stored) == sorted([*ORDER, "run hourly"])
    assert {row["status"] for row in stored} == {"failed"}
    assert {row["parent_run_id"] for row in stored if row["command"] != "run hourly"} == {
        "hourly-1"
    }
    assert len({row["run_id"] for row in stored}) == 5


def test_a_step_without_its_key_still_has_a_row(
    monkeypatch: pytest.MonkeyPatch, root: str, settings: Settings
) -> None:
    monkeypatch.delenv("EIA_API_KEY")
    with pytest.raises(HourlyRunError):
        run(root, load_settings())

    (row,) = [r for r in rows(root) if r["command"] == "ingest eia"]
    assert (row["status"], row["parent_run_id"]) == ("failed", "hourly-1")
    assert row["error_summary"] == "run failed: ConfigError"


def test_logs_are_json_and_hold_no_secret_or_exception_text(
    root: str, settings: Settings, steps: Steps
) -> None:
    stream = io.StringIO()
    configure_logging(stream=stream)
    steps.failing["ingest eia"] = RuntimeError(f"https://api.eia.gov/?api_key={SECRET}")

    with pytest.raises(HourlyRunError):
        run(root, settings)

    text = stream.getvalue()
    assert SECRET not in text
    assert "api.eia.gov" not in text
    lines = [json.loads(line) for line in text.splitlines()]
    (failed,) = [line for line in lines if line["event"] == "step failed"]
    assert (failed["source"], failed["parent_run_id"]) == ("eia", "hourly-1")
    assert failed["error_type"] == "RuntimeError"
    assert failed["run_id"] != "hourly-1"
    assert SECRET not in json.dumps(rows(root), default=str)
