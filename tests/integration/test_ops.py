"""Ops tables on local roots and Azurite, and two concurrent writers (specs/002 T9a, T9b).

FR-11, FR-12, AC-21. The two writers are separate processes, as in the SQ-3 spike: each reads
the watermarks, then waits at a barrier, so both have read the same version before either
writes. Azurite is an emulator: this says nothing about ADLS.
"""

import multiprocessing
import secrets
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from multiprocessing.queues import Queue
from multiprocessing.synchronize import Barrier

import pytest
from deltalake import DeltaTable

from gridcarbon import ops
from gridcarbon.config import Settings, load_settings
from gridcarbon.coverage import AdvanceOutcome, Mode, Stream
from gridcarbon.delta_io import create_if_missing, read_rows
from gridcarbon.ops import (
    WATERMARKS_SCHEMA,
    PipelineRun,
    RunStatus,
    advance_watermarks,
    pipeline_runs_uri,
    read_coverage,
    record_run,
    watermarks_uri,
)
from gridcarbon.sources.eia.config import RESPONDENTS
from gridcarbon.sources.eia.planner import FUEL_TYPE, REGION_REALISED
from gridcarbon.storage import delta_storage_options
from gridcarbon.windows import TimeWindow

pytestmark = pytest.mark.integration

_BARRIER_TIMEOUT_SECONDS = 30
_PROCESS_TIMEOUT_SECONDS = 60
HOUR = timedelta(hours=1)
START = datetime(2026, 12, 1, tzinfo=UTC)
NOW = datetime(2026, 12, 9, 10, tzinfo=UTC)


def hours(first: int, end: int) -> TimeWindow:
    return TimeWindow(START + first * HOUR, START + end * HOUR)


@pytest.fixture
def root(storage_root: str) -> str:
    return f"{storage_root}/{secrets.token_hex(8)}"


def open_table(uri: str, settings: Settings) -> DeltaTable:
    return DeltaTable(uri, storage_options=delta_storage_options(uri, settings).get_secret_value())


def advance(
    root: str, settings: Settings, window: TimeWindow, stream: Stream, run_id: str
) -> dict[str, AdvanceOutcome]:
    decisions = advance_watermarks(
        root,
        settings,
        source="eia",
        stream=stream,
        respondents=RESPONDENTS,
        chunk=window,
        run_id=run_id,
        updated_at=NOW,
    )
    return {respondent: decision.outcome for respondent, decision in decisions.items()}


def test_watermarks_advance_and_a_rerun_adds_no_commit(root: str, settings: Settings) -> None:
    assert read_coverage(root, settings, "eia") == {}
    advance(root, settings, hours(0, 24), REGION_REALISED, "run-1")
    advance(root, settings, hours(24, 48), REGION_REALISED, "run-2")
    advance(root, settings, hours(24, 48), REGION_REALISED, "run-3")

    assert read_coverage(root, settings, "eia") == {
        ("region-data", name): START + 47 * HOUR for name in RESPONDENTS
    }
    assert open_table(watermarks_uri(root), settings).version() == 2


def test_pipeline_runs_are_merged_on_run_id(root: str, settings: Settings) -> None:
    running = PipelineRun(
        run_id="run-1",
        source="eia",
        command="ingest eia",
        mode=Mode.REGULAR,
        status=RunStatus.RUNNING,
        started_at=NOW,
    )
    done = PipelineRun(
        run_id="run-1",
        source="eia",
        command="ingest eia",
        mode=Mode.REGULAR,
        status=RunStatus.SUCCEEDED,
        started_at=NOW,
        finished_at=NOW + HOUR,
        effective=hours(0, 72),
    )

    record_run(root, settings, running)
    record_run(root, settings, done)

    (row,) = read_rows(open_table(pipeline_runs_uri(root), settings))
    assert (row["status"], row["finished_at"]) == ("succeeded", NOW + HOUR)


# --- two writers ----------------------------------------------------------------------------


@dataclass(frozen=True)
class Writer:
    window: TimeWindow
    stream: Stream
    run_id: str


@dataclass(frozen=True)
class Result:
    run_id: str
    read_versions: tuple[int, ...]
    outcomes: dict[str, AdvanceOutcome]


def _write(root: str, writer: Writer, barrier: Barrier, results: "Queue[Result]") -> None:
    """One writer process. Any error ends it with a non-zero exit code."""
    versions: list[int] = []

    def read_then_wait(table: DeltaTable) -> list[dict[str, object]]:
        found = read_rows(table)
        versions.append(table.version())
        if len(versions) == 1:
            barrier.wait(_BARRIER_TIMEOUT_SECONDS)
        return found

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(ops, "read_rows", read_then_wait)
        outcomes = advance(root, load_settings(), writer.window, writer.stream, writer.run_id)
    results.put(Result(writer.run_id, tuple(versions), outcomes))


def write_concurrently(root: str, writers: Sequence[Writer]) -> dict[str, Result]:
    context = multiprocessing.get_context("spawn")
    barrier = context.Barrier(len(writers))
    results: Queue[Result] = context.Queue()
    processes = [
        context.Process(target=_write, args=(root, writer, barrier, results)) for writer in writers
    ]
    try:
        for process in processes:
            process.start()
        for process in processes:
            process.join(_PROCESS_TIMEOUT_SECONDS)
        assert [process.exitcode for process in processes] == [0] * len(processes)
        collected = [results.get(timeout=_PROCESS_TIMEOUT_SECONDS) for _ in processes]
    finally:
        for process in processes:
            if process.is_alive():
                process.kill()
                process.join()
    return {result.run_id: result for result in collected}


@pytest.fixture
def seeded(azurite_root: str, settings: Settings) -> str:
    """A root on Azurite whose `region-data` watermarks are at hour 23, at version 1."""
    root = f"{azurite_root}/{secrets.token_hex(8)}"
    advance(root, settings, hours(0, 24), REGION_REALISED, "seed")
    return root


def test_two_writers_of_one_watermark_keep_the_newer_value(seeded: str, settings: Settings) -> None:
    """AC-21: whichever commits first, the loser rereads and nothing moves backwards."""
    writers = [
        Writer(hours(24, 48), REGION_REALISED, "older"),
        Writer(hours(24, 96), REGION_REALISED, "newer"),
    ]

    results = write_concurrently(seeded, writers)

    older, newer = results["older"], results["newer"]
    assert (older.read_versions[0], newer.read_versions[0]) == (1, 1)
    # Exactly one conflicted and read again, at the winner's version.
    assert sorted([older.read_versions, newer.read_versions]) == [(1,), (1, 2)]
    if len(older.read_versions) == 2:  # it lost: on reread there is nothing left to do
        assert set(older.outcomes.values()) == {AdvanceOutcome.UNCHANGED}
        assert open_table(watermarks_uri(seeded), settings).version() == 2
    else:  # it won: the newer writer reread and advanced again
        assert set(older.outcomes.values()) == {AdvanceOutcome.ADVANCED}
        assert open_table(watermarks_uri(seeded), settings).version() == 3
    assert set(newer.outcomes.values()) == {AdvanceOutcome.ADVANCED}
    assert read_coverage(seeded, settings, "eia") == {
        ("region-data", name): START + 95 * HOUR for name in RESPONDENTS
    }


def test_two_writers_of_a_first_watermark_store_one_row_each(
    azurite_root: str, settings: Settings
) -> None:
    """Both insert new keys into the empty table: one conflicts, no row is duplicated."""
    root = f"{azurite_root}/{secrets.token_hex(8)}"
    create_if_missing(watermarks_uri(root), WATERMARKS_SCHEMA, settings)
    writers = [
        Writer(hours(0, 24), REGION_REALISED, "older"),
        Writer(hours(0, 48), REGION_REALISED, "newer"),
    ]

    results = write_concurrently(root, writers)

    assert sorted(result.read_versions for result in results.values()) == [(0,), (0, 1)]
    stored = read_rows(open_table(watermarks_uri(root), settings))
    assert sorted((str(row["respondent"]), row["covered_through"]) for row in stored) == [
        (name, START + 47 * HOUR) for name in RESPONDENTS
    ]


def test_two_writers_of_different_rows_both_end_up_stored(seeded: str, settings: Settings) -> None:
    """Whether delta-rs reports a conflict between different keys depends on the files each
    `MERGE` touches (D-52), so only the result is asserted."""
    writers = [
        Writer(hours(24, 48), REGION_REALISED, "region"),
        Writer(hours(0, 24), FUEL_TYPE, "fuel"),
    ]

    results = write_concurrently(seeded, writers)

    assert [result.read_versions[0] for result in results.values()] == [1, 1]
    assert read_coverage(seeded, settings, "eia") == {
        **{("region-data", name): START + 47 * HOUR for name in RESPONDENTS},
        **{("fuel-type-data", name): START + 23 * HOUR for name in RESPONDENTS},
    }
