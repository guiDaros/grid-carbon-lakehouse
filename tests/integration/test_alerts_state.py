"""`ops/alerts` on local lakes and on Azurite (specs/006, FR-8). The sender is replaced."""

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta

import pytest
from deltalake import DeltaTable

from gridcarbon import alerts
from gridcarbon.config import Settings, load_settings
from gridcarbon.delta_io import read_rows
from gridcarbon.storage import delta_storage_options, is_azure, local_path

pytestmark = pytest.mark.integration

NOW = datetime(2026, 12, 28, 12, tzinfo=UTC)


def test_state_is_kept_across_runs(
    storage_root: str,
    monkeypatch: pytest.MonkeyPatch,
    request: pytest.FixtureRequest,
) -> None:
    root = f"{storage_root}/{request.node.originalname}"
    configured = root if is_azure(root) else str(local_path(root))
    monkeypatch.setenv("GRIDCARBON_STORAGE_URI", configured)
    monkeypatch.setenv("GRIDCARBON_ALERT_WEBHOOK_URL", "https://example.invalid/fake-token-123456")
    settings = load_settings()
    sent: list[str] = []

    @contextmanager
    def sender(_: Settings) -> Iterator[object]:
        yield sent.append

    monkeypatch.setattr(alerts, "_sender", sender)

    def refuse(offset: int) -> None:
        at = NOW + timedelta(hours=offset)
        alerts.note_contention(root, settings, run_id=f"r{offset}", now=lambda: at)

    for offset in range(4):
        refuse(offset)

    assert len(sent) == 1
    uri = alerts.alerts_uri(root)
    options = delta_storage_options(uri, settings).get_secret_value()
    (row,) = read_rows(DeltaTable(uri, storage_options=options))
    assert (row["status"], row["occurrences"], row["last_sent_at"]) == (
        "open",
        4,
        NOW + timedelta(hours=2),
    )
