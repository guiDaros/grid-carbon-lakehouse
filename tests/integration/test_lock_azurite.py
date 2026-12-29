"""The run lock as a blob lease, on Azurite (specs/006, AC-1 to AC-4).

15 s is the shortest lease Azure grants, so two tests wait about that long. Azurite says
nothing about ADLS (not tested).
"""

import time
from pathlib import Path

import pytest
from azure.storage.blob import BlobLeaseClient, BlobServiceClient
from lock_support import holder_process

from gridcarbon.config import Settings
from gridcarbon.lock import LockHeldError, run_lock
from gridcarbon.storage import azure_blob, lock_uri

pytestmark = pytest.mark.integration

LEASE = 15


@pytest.fixture
def root(azurite_root: str, request: pytest.FixtureRequest) -> str:
    return f"{azurite_root}/{request.node.name}"


def is_held(root: str, settings: Settings) -> bool:
    try:
        with run_lock(root, settings, lease_seconds=LEASE):
            return False
    except LockHeldError:
        return True


def test_a_second_holder_is_refused_and_a_released_lease_is_free(
    root: str, settings: Settings
) -> None:
    with run_lock(root, settings):
        assert is_held(root, settings)
    assert not is_held(root, settings)


def test_a_killed_holder_blocks_until_the_lease_expires_and_no_longer(
    root: str, settings: Settings, tmp_path: Path
) -> None:
    with holder_process(root, tmp_path, lease_seconds=LEASE) as kill:
        assert is_held(root, settings)
        kill()
        killed_at = time.monotonic()
        assert is_held(root, settings)  # unlike a local lock, not freed by the death itself

        while is_held(root, settings):
            assert time.monotonic() - killed_at < LEASE + 5
            time.sleep(0.5)


def test_the_lease_is_renewed_while_held(root: str, settings: Settings) -> None:
    with run_lock(root, settings, lease_seconds=LEASE, renew_seconds=5) as lock:
        time.sleep(LEASE + 3)
        assert is_held(root, settings)
        assert not lock.lost


def test_a_broken_lease_marks_the_lock_lost(
    root: str, settings: Settings, azurite_client: BlobServiceClient
) -> None:
    connection, container, name = azure_blob(lock_uri(root), settings)
    assert connection.get_secret_value()
    with run_lock(root, settings, lease_seconds=LEASE, renew_seconds=0.2) as lock:
        blob = azurite_client.get_blob_client(container, name)
        BlobLeaseClient(blob).break_lease(lease_break_period=0)
        # Someone else now holds it, so the renewal is refused.
        other = blob.acquire_lease(lease_duration=LEASE)
        deadline = time.monotonic() + 5
        while not lock.lost:
            assert time.monotonic() < deadline
            time.sleep(0.1)
        other.release()
