"""Single-flight: at most one writing command per lake at a time (specs/006, D-4 to D-6).

`run_lock` guards the file or blob at `storage.lock_uri(root)`:

- local root: an exclusive OS lock on the file (`flock` on Linux, `msvcrt.locking` on
  Windows). The kernel releases it when the process ends, however it ends, so there is no
  timeout. The file itself stays.
- `az://` root: a lease on the blob, `LEASE_SECONDS` long and renewed every `RENEW_SECONDS`
  by a thread. A killed process therefore blocks others for at most `LEASE_SECONDS`.

A second holder is refused at once (`LockHeldError`); nothing waits. A lease can be lost (the
storage was unreachable for longer than it lasts). `RunLock.lost` then turns true; it does not
stop the work already running (no fencing), so callers check it between steps and at the end.
"""

import os
import sys
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Final

import structlog
from azure.core.exceptions import HttpResponseError, ResourceExistsError
from azure.storage.blob import BlobLeaseClient, BlobServiceClient

from gridcarbon.config import Settings
from gridcarbon.storage import azure_blob, is_azure, local_path, lock_uri

if sys.platform == "win32":
    import msvcrt
else:
    import fcntl

# D-5. The longest and the renewal of an Azure lease that is not infinite (15 to 60 s allowed).
LEASE_SECONDS: Final = 60
RENEW_SECONDS: Final = 20.0
_TIMEOUT_SECONDS: Final = 10
# The service says the lease is no longer ours.
_LEASE_GONE: Final = (404, 409, 412)

_log = structlog.get_logger(__name__)


class LockError(RuntimeError):
    """The message is fixed text: safe to log."""


class LockHeldError(LockError):
    """Another process holds the lock."""


class LockLostError(LockError):
    """The lease expired while this process still believed it held it."""


class RunLock:
    """A held lock."""

    def __init__(self) -> None:
        self._lost = threading.Event()

    @property
    def lost(self) -> bool:
        return self._lost.is_set()

    def mark_lost(self) -> None:
        self._lost.set()

    def ensure_held(self) -> None:
        if self.lost:
            raise LockLostError(
                "the run lock was lost while the command ran; another command may have overlapped"
            )


@contextmanager
def run_lock(
    root: str,
    settings: Settings,
    *,
    lease_seconds: int = LEASE_SECONDS,
    renew_seconds: float = RENEW_SECONDS,
) -> Iterator[RunLock]:
    """Hold the lock of the lake at `root` for the block, or raise `LockHeldError` at once.

    `lease_seconds` and `renew_seconds` apply to `az://` only.
    """
    uri = lock_uri(root)
    if is_azure(uri):
        with _blob_lease(uri, settings, lease_seconds, renew_seconds) as lock:
            yield lock
    else:
        with _file_lock(local_path(uri)) as lock:
            yield lock


def _held() -> LockHeldError:
    return LockHeldError("another gridcarbon command holds the run lock; try again when it ends")


@contextmanager
def _file_lock(path: Path) -> Iterator[RunLock]:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor = os.open(path, os.O_RDWR | os.O_CREAT, 0o644)
    try:
        try:
            _lock_descriptor(descriptor)
        except (BlockingIOError, PermissionError):
            raise _held() from None
        yield RunLock()
    finally:
        # Closing releases the lock on both platforms.
        os.close(descriptor)


def _lock_descriptor(descriptor: int) -> None:
    if sys.platform == "win32":
        msvcrt.locking(descriptor, msvcrt.LK_NBLCK, 1)
    else:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)


@contextmanager
def _blob_lease(
    uri: str, settings: Settings, lease_seconds: int, renew_seconds: float
) -> Iterator[RunLock]:
    connection_string, container, name = azure_blob(uri, settings)
    # No retries inside the SDK: they could outlast the lease. The renewal loop retries.
    with BlobServiceClient.from_connection_string(
        connection_string.get_secret_value(),
        retry_total=0,
        connection_timeout=_TIMEOUT_SECONDS,
        read_timeout=_TIMEOUT_SECONDS,
    ) as service:
        blob = service.get_blob_client(container, name)
        try:
            blob.upload_blob(b"", overwrite=False)
        except ResourceExistsError:
            pass
        except HttpResponseError as error:
            if error.status_code != 412:  # leased, so it exists
                raise
        try:
            lease = blob.acquire_lease(lease_duration=lease_seconds)
        except HttpResponseError as error:
            if error.status_code == 409:
                raise _held() from None
            raise

        lock = RunLock()
        stop = threading.Event()
        renewer = threading.Thread(
            target=_renew,
            args=(lease, lock, stop, lease_seconds, renew_seconds),
            name="gridcarbon-lease",
            daemon=True,
        )
        renewer.start()
        try:
            yield lock
        finally:
            stop.set()
            renewer.join()
            try:
                lease.release()
            except Exception as error:  # it expires by itself; never hide the block's error
                _log.warning("could not release the run lock", error_type=type(error).__name__)


def _renew(
    lease: BlobLeaseClient,
    lock: RunLock,
    stop: threading.Event,
    lease_seconds: int,
    renew_seconds: float,
) -> None:
    renewed_at = time.monotonic()
    while not stop.wait(renew_seconds):
        attempted_at = time.monotonic()
        try:
            lease.renew()
            renewed_at = attempted_at
        except Exception as error:
            status = getattr(error, "status_code", None)
            # Lost if the service says so, or if it would expire before the next attempt.
            expiring = time.monotonic() - renewed_at + renew_seconds >= lease_seconds
            if status in _LEASE_GONE or expiring:
                lock.mark_lost()
                _log.error("run lock lost", error_type=type(error).__name__)
                return
            _log.warning("could not renew the run lock", error_type=type(error).__name__)
