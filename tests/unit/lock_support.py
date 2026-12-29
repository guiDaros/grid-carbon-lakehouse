"""A second process holding the run lock, for unit and integration tests (specs/006)."""

import os
import signal
import subprocess
import sys
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path

HOLDER = Path(__file__).resolve().parents[1] / "tools" / "hold_lock.py"


@contextmanager
def holder_process(root: str, cwd: Path, lease_seconds: int = 60) -> Iterator[Callable[[], None]]:
    """Yield once another process holds the lock of `root`; the value kills it, without cleanup."""
    process = subprocess.Popen(  # noqa: S603 - our own script
        [sys.executable, str(HOLDER), root, str(lease_seconds)],
        cwd=cwd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    pid: int | None = None

    def kill() -> None:
        nonlocal pid
        if pid is not None:
            # The holder's own id: on Windows a venv's `python.exe` is a launcher.
            if sys.platform == "win32":
                os.kill(pid, signal.SIGTERM)  # `TerminateProcess`: no cleanup runs
            else:
                os.kill(pid, signal.SIGKILL)
            pid = None
            process.wait(timeout=30)

    try:
        assert process.stdout is not None
        line = process.stdout.readline()
        if not line.strip().isdigit():
            process.kill()
            raise AssertionError(f"the holder did not take the lock: {process.communicate()[1]}")
        pid = int(line)
        yield kill
    finally:
        kill()
        process.kill()
        process.communicate(timeout=30)
