"""SQ-3: what happens when two writers commit to the same table on Azurite?

Each writer is a separate process, as two pipeline jobs would be. Both open the table at
version 1 and only then wait for each other at a barrier, so neither can commit before
both have loaded that version. A writer opening later would see the other commit, and the
two writes would simply be sequential.

Azurite is an emulator: these results say nothing about ADLS (re-check in week 6).
"""

import multiprocessing
import secrets
from collections.abc import Sequence
from dataclasses import dataclass
from multiprocessing.queues import Queue
from multiprocessing.synchronize import Barrier
from typing import Literal

import pytest
from deltalake import CommitProperties, write_deltalake
from deltalake.exceptions import CommitFailedError

from gridcarbon.config import Settings, load_settings
from gridcarbon.storage import Layer, Source, table_uri

from .spike_support import (
    INITIAL,
    Row,
    arrow_table,
    create_with_rows,
    merge_into,
    open_table,
    read_rows,
)

pytestmark = pytest.mark.integration

# Generous, for a slow CI runner: they only bound how long a broken test can hang.
_BARRIER_TIMEOUT_SECONDS = 30
_PROCESS_TIMEOUT_SECONDS = 60

_HOUR = INITIAL[0][1]
_STARTING_VERSION = 1  # `create_table` is version 0, the initial rows are version 1

Operation = Literal["append", "merge"]


@dataclass(frozen=True)
class Outcome:
    writer: int
    loaded_version: int
    committed: bool  # False: the commit raised `CommitFailedError`


def _write(
    writer: int,
    uri: str,
    operation: Operation,
    rows: Sequence[Row],
    max_commit_retries: int | None,
    barrier: Barrier,
    results: "Queue[Outcome]",
) -> None:
    """One writer process. Any other error ends it with a non-zero exit code."""
    table = open_table(uri, load_settings())
    loaded_version = table.version()
    barrier.wait(_BARRIER_TIMEOUT_SECONDS)

    # Both operations use the handle opened above; opening again would load newer versions.
    properties = CommitProperties(max_commit_retries=max_commit_retries)
    try:
        if operation == "append":
            write_deltalake(table, arrow_table(rows), mode="append", commit_properties=properties)
        else:
            merge_into(table, rows, commit_properties=properties)
    except CommitFailedError:
        results.put(Outcome(writer, loaded_version, committed=False))
    else:
        results.put(Outcome(writer, loaded_version, committed=True))


def write_concurrently(
    uri: str,
    operation: Operation,
    changes: Sequence[Sequence[Row]],
    max_commit_retries: int | None = None,
) -> list[Outcome]:
    """Run one writer per item of `changes`; return their outcomes in the same order."""
    # `spawn` on every platform: forking a process that has delta-rs threads is unsafe.
    context = multiprocessing.get_context("spawn")
    barrier = context.Barrier(len(changes))
    results: Queue[Outcome] = context.Queue()
    processes = [
        context.Process(
            target=_write,
            args=(writer, uri, operation, rows, max_commit_retries, barrier, results),
        )
        for writer, rows in enumerate(changes)
    ]
    try:
        for process in processes:
            process.start()
        for process in processes:
            process.join(_PROCESS_TIMEOUT_SECONDS)
        # `None` is a writer still running; its traceback, if any, is in the captured stderr.
        assert [process.exitcode for process in processes] == [0] * len(processes)
        # Reading after `join` is safe only because each result fits in the pipe buffer.
        outcomes = [results.get(timeout=_PROCESS_TIMEOUT_SECONDS) for _ in processes]
    finally:
        for process in processes:
            if process.is_alive():
                process.kill()
                process.join()

    outcomes.sort(key=lambda outcome: outcome.writer)
    # The precondition of every test here: all writers started from the same version.
    assert [outcome.loaded_version for outcome in outcomes] == [_STARTING_VERSION] * len(changes)
    return outcomes


def upserted(rows: Sequence[Row], changes: Sequence[Row]) -> list[Row]:
    """The expected contents after applying `changes` to `rows`, ordered by key."""
    by_key = {(region, ts): (region, ts, value) for region, ts, value in [*rows, *changes]}
    return [by_key[key] for key in sorted(by_key)]


@pytest.fixture
def concurrent_table(azurite_root: str, settings: Settings) -> str:
    """A table on Azurite holding `INITIAL`, at version 1."""
    uri = table_uri(azurite_root, Layer.SILVER, Source.EIA, f"sq3_{secrets.token_hex(8)}")
    create_with_rows(uri, settings, INITIAL)
    return uri


_APPENDS: list[list[Row]] = [[("miso", _HOUR, 1.0)], [("pjm", _HOUR, 2.0)]]


def test_concurrent_appends_both_succeed(concurrent_table: str, settings: Settings) -> None:
    outcomes = write_concurrently(concurrent_table, "append", _APPENDS)

    assert [outcome.committed for outcome in outcomes] == [True, True]
    table = open_table(concurrent_table, settings)
    assert table.version() == 3
    assert sorted(commit["version"] for commit in table.history()) == [0, 1, 2, 3]
    expected = upserted(INITIAL, [*_APPENDS[0], *_APPENDS[1]])
    assert read_rows(concurrent_table, settings) == expected


def test_concurrent_appends_collide_without_commit_retries(
    concurrent_table: str, settings: Settings
) -> None:
    """Control for the test above: the writers do collide, and delta-rs retries are what
    let both appends through."""
    outcomes = write_concurrently(concurrent_table, "append", _APPENDS, max_commit_retries=0)

    assert sorted(outcome.committed for outcome in outcomes) == [False, True]
    (winner,) = [outcome.writer for outcome in outcomes if outcome.committed]
    assert open_table(concurrent_table, settings).version() == 2
    assert read_rows(concurrent_table, settings) == upserted(INITIAL, _APPENDS[winner])


@pytest.mark.parametrize(
    "changes",
    [
        # The same existing key, as two runs moving one watermark would.
        [[("ciso", _HOUR, 201.0)], [("ciso", _HOUR, 202.0)]],
        # A key in neither version: a conflict here means no duplicate row.
        [[("miso", _HOUR, 201.0)], [("miso", _HOUR, 202.0)]],
        # Unrelated keys conflict too: two jobs cannot assume they are independent.
        [[("ciso", _HOUR, 201.0)], [("erco", _HOUR, 202.0)]],
    ],
    ids=["same row", "first insert of the same key", "different rows"],
)
def test_one_of_two_concurrent_merges_fails(
    concurrent_table: str, settings: Settings, changes: list[list[Row]]
) -> None:
    outcomes = write_concurrently(concurrent_table, "merge", changes)

    assert sorted(outcome.committed for outcome in outcomes) == [False, True]
    (winner,) = [outcome.writer for outcome in outcomes if outcome.committed]
    assert open_table(concurrent_table, settings).version() == 2
    # Only the winner's change: nothing lost, nothing duplicated, nothing half applied.
    assert read_rows(concurrent_table, settings) == upserted(INITIAL, changes[winner])
