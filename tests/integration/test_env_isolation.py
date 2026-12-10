"""Integration tests never read the checkout's `.env` (`conftest.without_dotenv`).

Settings read `.env` from the working directory only, so it is enough that there is none,
in this process and in the ones the tests spawn.
"""

import multiprocessing
from multiprocessing.queues import Queue
from pathlib import Path

import pytest

pytestmark = pytest.mark.integration

REPO_ROOT = Path(__file__).resolve().parents[2]
_TIMEOUT_SECONDS = 60


def _report(results: "Queue[tuple[str, bool]]") -> None:
    results.put((str(Path.cwd()), Path(".env").exists()))


def test_the_working_directory_holds_no_dotenv() -> None:
    assert Path.cwd() != REPO_ROOT
    assert not Path(".env").exists()


def test_a_spawned_process_inherits_the_isolation() -> None:
    context = multiprocessing.get_context("spawn")
    results: Queue[tuple[str, bool]] = context.Queue()
    process = context.Process(target=_report, args=(results,))
    process.start()
    process.join(_TIMEOUT_SECONDS)

    assert process.exitcode == 0
    assert results.get(timeout=_TIMEOUT_SECONDS) == (str(Path.cwd()), False)
