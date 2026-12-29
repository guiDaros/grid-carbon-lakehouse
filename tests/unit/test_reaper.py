"""`reap_stale_runs` and the `parent_run_id` upgrade of `ops.pipeline_runs` (specs/006)."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from deltalake import DeltaTable, Schema

from gridcarbon.config import Settings, load_settings
from gridcarbon.coverage import Mode
from gridcarbon.delta_io import create_if_missing, read_rows
from gridcarbon.ops import (
    PIPELINE_RUNS_SCHEMA,
    PipelineRun,
    RunStatus,
    pipeline_runs_uri,
    reap_stale_runs,
    record_run,
)

NOW = datetime(2026, 12, 28, 12, tzinfo=UTC)
OLDER = timedelta(hours=2)


@pytest.fixture
def settings() -> Settings:
    return load_settings()


@pytest.fixture
def root(tmp_path: Path) -> str:
    return (tmp_path / "lake").as_uri()


def running(run_id: str, age: timedelta, parent: str | None = None) -> PipelineRun:
    return PipelineRun(
        run_id=run_id,
        source="eia",
        command="ingest eia",
        mode=Mode.REGULAR,
        status=RunStatus.RUNNING,
        started_at=NOW - age,
        parent_run_id=parent,
    )


def rows(root: str) -> dict[object, dict[str, object]]:
    return {row["run_id"]: row for row in read_rows(DeltaTable(pipeline_runs_uri(root)))}


def reap(root: str, settings: Settings, current: str = "me") -> list[str]:
    return reap_stale_runs(root, settings, now=NOW, older_than=OLDER, current_run_id=current)


def test_only_stale_running_rows_are_abandoned(root: str, settings: Settings) -> None:
    second = timedelta(seconds=1)
    record_run(root, settings, running("stale", OLDER + second))
    record_run(root, settings, running("at-threshold", OLDER))
    record_run(root, settings, running("recent", second))
    done = running("done", 2 * OLDER)
    record_run(
        root,
        settings,
        PipelineRun(**{**done.__dict__, "status": RunStatus.SUCCEEDED, "finished_at": NOW - OLDER}),
    )

    assert reap(root, settings) == ["stale"]

    stored = rows(root)
    assert {name: row["status"] for name, row in stored.items()} == {
        "stale": "abandoned",
        "at-threshold": "running",
        "recent": "running",
        "done": "succeeded",
    }
    assert stored["stale"]["finished_at"] == NOW
    assert stored["stale"]["started_at"] == NOW - OLDER - second
    assert "abandoned" in str(stored["stale"]["error_summary"])


def test_the_lock_holder_is_never_touched(root: str, settings: Settings) -> None:
    record_run(root, settings, running("me", 10 * OLDER))
    record_run(root, settings, running("my-step", 10 * OLDER, parent="me"))

    assert reap(root, settings) == []
    assert {row["status"] for row in rows(root).values()} == {"running"}


def test_a_second_reap_adds_no_commit(root: str, settings: Settings) -> None:
    record_run(root, settings, running("stale", 2 * OLDER))
    reap(root, settings)
    version = DeltaTable(pipeline_runs_uri(root)).version()

    assert reap(root, settings) == []
    assert DeltaTable(pipeline_runs_uri(root)).version() == version


def test_no_table_is_created(root: str, settings: Settings) -> None:
    assert reap(root, settings) == []
    assert not DeltaTable.is_deltatable(pipeline_runs_uri(root))


def test_a_table_from_before_spec_006_is_upgraded_in_place(root: str, settings: Settings) -> None:
    old = Schema([f for f in PIPELINE_RUNS_SCHEMA.fields if f.name != "parent_run_id"])
    create_if_missing(pipeline_runs_uri(root), old, settings)

    record_run(root, settings, running("child", 2 * OLDER, parent="p"))
    assert rows(root)["child"]["parent_run_id"] == "p"
    assert reap(root, settings) == ["child"]

    table = DeltaTable(pipeline_runs_uri(root))
    protocol = table.protocol()
    assert (protocol.min_reader_version, protocol.min_writer_version) == (1, 2)
    assert table.schema() == PIPELINE_RUNS_SCHEMA
