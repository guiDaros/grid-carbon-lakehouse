"""The run lock on local storage (specs/006, AC-1 to AC-3). Azurite: `test_lock_azurite.py`."""

import time
from pathlib import Path

import pytest
from lock_support import holder_process

from gridcarbon.config import Settings, load_settings
from gridcarbon.lock import LockHeldError, LockLostError, RunLock, run_lock


@pytest.fixture
def settings() -> Settings:
    return load_settings()


@pytest.fixture(params=["lake", "lake with space"])
def root(request: pytest.FixtureRequest, tmp_path: Path) -> str:
    return (tmp_path / str(request.param)).as_uri()


def acquire_within(root: str, settings: Settings, seconds: float) -> None:
    deadline = time.monotonic() + seconds
    while True:
        try:
            with run_lock(root, settings):
                return
        except LockHeldError:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.05)


def test_a_second_holder_is_refused_and_a_released_lock_is_free(
    root: str, settings: Settings
) -> None:
    with run_lock(root, settings), pytest.raises(LockHeldError), run_lock(root, settings):
        pytest.fail("two holders")
    with run_lock(root, settings) as lock:
        assert not lock.lost


def test_the_lock_is_released_when_the_block_raises(root: str, settings: Settings) -> None:
    with pytest.raises(RuntimeError), run_lock(root, settings):
        raise RuntimeError("boom")
    with run_lock(root, settings):
        pass


def test_another_process_is_refused_until_the_holder_is_killed(
    root: str, settings: Settings, tmp_path: Path
) -> None:
    with holder_process(root, tmp_path) as kill:
        started = time.monotonic()
        with pytest.raises(LockHeldError), run_lock(root, settings):
            pytest.fail("two holders")
        assert time.monotonic() - started < 5  # refused, not queued

        kill()
        # No timeout to wait for: the kernel frees it. A moment is allowed for Windows.
        acquire_within(root, settings, 5)


def test_a_lost_lock_is_reported() -> None:
    lock = RunLock()
    lock.ensure_held()
    lock.mark_lost()
    with pytest.raises(LockLostError):
        lock.ensure_held()
