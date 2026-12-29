"""`ops/pipeline_runs` on local (`file://`) tables (specs/002 T9b).

FR-12, AC-22 (partial: that a run writes its row is the orchestration, T10).
"""

import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from arro3.core import Table
from deltalake import DeltaTable

from gridcarbon import ops
from gridcarbon.config import Settings, load_settings
from gridcarbon.coverage import Mode
from gridcarbon.delta_io import MergeCounts, Update, merge, read_rows
from gridcarbon.ops import (
    PipelineRun,
    RunError,
    RunStatus,
    StreamCounts,
    pipeline_runs_uri,
    record_run,
)
from gridcarbon.sources.eia.client import EiaError
from gridcarbon.sources.eia.planner import REGION_FORECAST, REGION_REALISED
from gridcarbon.windows import TimeWindow

STARTED = datetime(2026, 12, 9, 10, 0, 0, 123456, tzinfo=UTC)
FINISHED = STARTED + timedelta(minutes=2)
REQUESTED = TimeWindow(datetime(2026, 12, 1, tzinfo=UTC), datetime(2026, 12, 2, tzinfo=UTC))
EFFECTIVE = TimeWindow(datetime(2026, 11, 28, tzinfo=UTC), datetime(2026, 12, 2, tzinfo=UTC))
FAKE_KEY = "FAKEKEY0123456789abcdef"

RUNNING = PipelineRun(
    run_id="run-1",
    source="eia",
    command="ingest eia",
    mode=Mode.BACKFILL,
    status=RunStatus.RUNNING,
    started_at=STARTED,
    requested=REQUESTED,
    effective=EFFECTIVE,
)
COUNTS = {
    REGION_REALISED: StreamCounts(1, 2, 100, 90, 3, 1),
    REGION_FORECAST: StreamCounts(chunks=1, pages=1, rows_fetched=10, inserted=10),
}
SUCCEEDED = replace(RUNNING, status=RunStatus.SUCCEEDED, finished_at=FINISHED, route_counts=COUNTS)


@pytest.fixture
def settings(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Settings:
    monkeypatch.setenv("GRIDCARBON_STORAGE_URI", str(tmp_path / "lake"))
    return load_settings()


@pytest.fixture
def root(settings: Settings) -> str:
    return settings.require_storage_uri()


def rows(root: str) -> dict[object, dict[str, object]]:
    return {row["run_id"]: row for row in read_rows(DeltaTable(pipeline_runs_uri(root)))}


def version(root: str) -> int:
    return DeltaTable(pipeline_runs_uri(root)).version()


def test_a_successful_run_has_one_row(root: str, settings: Settings) -> None:
    record_run(root, settings, RUNNING)
    assert rows(root)["run-1"]["status"] == "running"
    assert rows(root)["run-1"]["finished_at"] is None
    assert rows(root)["run-1"]["route_counts"] == "{}"

    record_run(root, settings, SUCCEEDED)

    stored = rows(root)
    assert list(stored) == ["run-1"]
    row = stored["run-1"]
    counts = row.pop("route_counts")
    assert row == {
        "run_id": "run-1",
        "source": "eia",
        "command": "ingest eia",
        "mode": "backfill",
        "status": "succeeded",
        "requested_start": REQUESTED.start,
        "requested_end": REQUESTED.end,
        "effective_start": EFFECTIVE.start,
        "effective_end": EFFECTIVE.end,
        "started_at": STARTED,
        "finished_at": FINISHED,
        "error_summary": None,
        "parent_run_id": None,
    }
    assert isinstance(counts, str)
    assert json.loads(counts) == {
        "region-data": {
            "chunks": 1,
            "pages": 2,
            "rows_fetched": 100,
            "inserted": 90,
            "updated": 3,
            "quarantined": 1,
        },
        "region-data:forecast": {
            "chunks": 1,
            "pages": 1,
            "rows_fetched": 10,
            "inserted": 10,
            "updated": 0,
            "quarantined": 0,
        },
    }


def test_a_failed_run_has_one_row_without_the_message_or_a_secret(
    root: str, settings: Settings
) -> None:
    error = EiaError(
        f"https://api.eia.gov/v2/?api_key={FAKE_KEY}", route="region-data", status_code=503
    )
    failed = replace(
        RUNNING,
        status=RunStatus.FAILED,
        finished_at=FINISHED,
        error=RunError.from_exception(error, REGION_FORECAST, REQUESTED),
    )
    record_run(root, settings, RUNNING)

    record_run(root, settings, failed)

    row = rows(root)["run-1"]
    assert row["status"] == "failed"
    assert row["finished_at"] == FINISHED
    assert row["error_summary"] == (
        "run failed: EiaError; stream region-data:forecast; "
        "chunk [2026-12-01T00:00:00+00:00, 2026-12-02T00:00:00+00:00); status 503"
    )
    assert FAKE_KEY not in repr(row)
    assert "api.eia.gov" not in repr(row)


def test_a_planning_failure_is_one_write_with_no_effective_window(
    root: str, settings: Settings
) -> None:
    failed = PipelineRun(
        run_id="run-2",
        source="eia",
        command="ingest eia",
        mode=Mode.REGULAR,
        status=RunStatus.FAILED,
        started_at=STARTED,
        finished_at=FINISHED,
        error=RunError.from_exception(RuntimeError(FAKE_KEY)),
    )

    record_run(root, settings, failed)

    row = rows(root)["run-2"]
    assert (row["requested_start"], row["effective_start"], row["effective_end"]) == (
        None,
        None,
        None,
    )
    assert row["error_summary"] == "run failed: RuntimeError"
    assert version(root) == 1


def test_writing_the_same_state_again_adds_no_commit(root: str, settings: Settings) -> None:
    record_run(root, settings, SUCCEEDED)

    record_run(root, settings, SUCCEEDED)

    assert version(root) == 1


def test_the_end_of_a_run_keeps_what_the_first_write_set(root: str, settings: Settings) -> None:
    record_run(root, settings, RUNNING)

    record_run(root, settings, replace(SUCCEEDED, started_at=FINISHED, requested=None))

    row = rows(root)["run-1"]
    assert (row["started_at"], row["requested_start"]) == (STARTED, REQUESTED.start)


def test_each_run_has_its_own_row(root: str, settings: Settings) -> None:
    record_run(root, settings, SUCCEEDED)
    record_run(root, settings, replace(RUNNING, run_id="run-2"))

    assert {run_id: row["status"] for run_id, row in rows(root).items()} == {
        "run-1": "succeeded",
        "run-2": "running",
    }


def test_a_concurrent_write_of_the_same_run_is_retried(
    root: str, settings: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    record_run(root, settings, replace(RUNNING, run_id="run-2"))
    calls: list[int] = []

    def merge_after_another_writer(
        table: DeltaTable, data: Table, keys: tuple[str, ...], update: Update
    ) -> MergeCounts:
        calls.append(table.version())
        if len(calls) == 1:
            record_run(root, settings, RUNNING)
        return merge(table, data, keys, update)

    monkeypatch.setattr(ops, "merge", merge_after_another_writer)

    record_run(root, settings, SUCCEEDED)

    # Ours (stale), the other writer's, then ours again on the reopened table.
    assert calls == [1, 1, 2]
    assert {run_id: row["status"] for run_id, row in rows(root).items()} == {
        "run-1": "succeeded",
        "run-2": "running",
    }


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"finished_at": FINISHED}, "finished_at"),
        ({"status": RunStatus.SUCCEEDED}, "finished_at"),
        ({"status": RunStatus.FAILED, "finished_at": FINISHED}, "error"),
        ({"error": RunError("X")}, "error"),
        ({"started_at": datetime(2026, 12, 9)}, "started_at"),  # noqa: DTZ001 - naive on purpose
    ],
)
def test_an_inconsistent_run_is_refused(changes: dict[str, object], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        replace(RUNNING, **changes)  # type: ignore[arg-type]  # deliberately wrong values


def test_a_detail_from_config_is_added_to_the_error_summary(root: str, settings: Settings) -> None:
    """specs/003: `RunError.detail`, built by the caller from configuration values only."""
    error = RunError.from_exception(
        RuntimeError(FAKE_KEY), REGION_REALISED, REQUESTED, detail="zone DE-LU"
    )
    failed = replace(RUNNING, status=RunStatus.FAILED, finished_at=FINISHED, error=error)

    record_run(root, settings, failed)

    assert rows(root)["run-1"]["error_summary"] == (
        "run failed: RuntimeError; stream region-data; zone DE-LU; "
        "chunk [2026-12-01T00:00:00+00:00, 2026-12-02T00:00:00+00:00)"
    )
    assert FAKE_KEY not in repr(rows(root))


def test_empty_zones_are_written_to_route_counts_only_when_there_are_some(
    root: str, settings: Settings
) -> None:
    """specs/003, D-35: a source that never sets them keeps its `route_counts` text as it was."""
    counts = {
        REGION_REALISED: StreamCounts(chunks=1),
        REGION_FORECAST: StreamCounts(chunks=1, empty_zones=("ES", "FR")),
    }

    record_run(root, settings, replace(SUCCEEDED, route_counts=counts))

    stored = json.loads(str(rows(root)["run-1"]["route_counts"]))
    assert "empty_zones" not in stored["region-data"]
    assert stored["region-data:forecast"]["empty_zones"] == ["ES", "FR"]
    assert list(stored["region-data"]) == sorted(
        ["chunks", "pages", "rows_fetched", "inserted", "updated", "quarantined"]
    )


def test_deleted_and_null_hours_are_written_only_by_a_run_that_sets_them(
    root: str, settings: Settings
) -> None:
    """specs/005, FR-14: `deleted` 0 is a count and is written; the ingest rows are unchanged."""
    counts = {
        REGION_REALISED: StreamCounts(chunks=1),
        REGION_FORECAST: StreamCounts(deleted=0, null_hours={"CISO": 2, "FR": 0}),
    }

    record_run(root, settings, replace(SUCCEEDED, route_counts=counts))

    stored = json.loads(str(rows(root)["run-1"]["route_counts"]))
    assert not {"deleted", "null_hours"} & set(stored["region-data"])
    assert stored["region-data:forecast"]["deleted"] == 0
    assert stored["region-data:forecast"]["null_hours"] == {"CISO": 2, "FR": 0}
