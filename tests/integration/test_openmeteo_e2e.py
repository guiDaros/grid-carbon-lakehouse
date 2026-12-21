"""`gridcarbon ingest openmeteo` end to end, on a local lake and on Azurite (specs/004, T8).

Only the CLI is driven. HTTP is mocked with respx from the recorded fixtures (see
`openmeteo_ingest_support`; a revision and empty answers are made in memory), so this says nothing
about Open-Meteo, and Azurite says nothing about ADLS. Nothing waits and no network is used.

FR-1, NFR-4, NFR-5, NFR-7; AC-1, AC-8, AC-14, AC-15, AC-16, AC-18, AC-19, AC-20, AC-22, AC-26.
"""

import logging
import secrets
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
import respx
import structlog
from openmeteo_ingest_support import (
    BACKFILL,
    BACKFILL_AT,
    BACKFILL_WINDOW,
    END,
    HOUR,
    NAMES,
    REGULAR,
    RUN_AT,
    FakeOpenMeteo,
    bronze,
    counts,
    coverage,
    editing,
    fixture_bytes,
    invoke,
    logged,
    runs,
    set_up_lake,
    set_values,
    silver,
    versions,
)

pytestmark = pytest.mark.integration

ROWS = 5 * ((BACKFILL_WINDOW[1] - BACKFILL_WINDOW[0]) // HOUR)
REVISED_TIME = "2026-12-20T05:00"
REVISED_ROW = ("FR", datetime(2026, 12, 20, 5, tzinfo=UTC))


@pytest.fixture(autouse=True)
def restored_logging() -> Iterator[None]:
    """The CLI points the root logger at the runner's `stderr`, which is closed afterwards."""
    root = logging.getLogger()
    handlers, level = list(root.handlers), root.level
    yield
    logging.captureWarnings(False)
    root.handlers = handlers
    root.setLevel(level)
    structlog.reset_defaults()


@pytest.fixture
def api() -> Iterator[FakeOpenMeteo]:
    # Only httpx is intercepted: delta-rs and the Azure SDK do not use it.
    with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        yield FakeOpenMeteo(router)


@pytest.fixture(params=["local", "az"])
def lake(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> str:
    """An empty lake, configured through the environment only."""
    if request.param == "az":
        # Requested here only, so that the local variant creates no container.
        value = f"{request.getfixturevalue('azurite_root')}/{secrets.token_hex(8)}"
    else:
        value = str(tmp_path / "lake")
    return set_up_lake(monkeypatch, value)


def assert_json_log_lines(result: Any, window: tuple[datetime, datetime]) -> None:  # noqa: ANN401
    lines = logged(result)
    assert lines
    assert len({line["run_id"] for line in lines}) == 1
    for line in lines:
        assert line["source"] == "openmeteo"
        assert line["window_start"] == window[0].isoformat()
        assert line["window_end"] == window[1].isoformat()


def test_backfill_regular_rerun_revision_and_no_data(
    monkeypatch: pytest.MonkeyPatch, lake: str, api: FakeOpenMeteo
) -> None:
    # --- 1. backfill ---
    first = invoke(monkeypatch, BACKFILL, at=BACKFILL_AT)

    assert first.exit_code == 0, first.stderr
    assert_json_log_lines(first, BACKFILL_WINDOW)
    assert api.zones() == NAMES
    assert len(silver(lake)) == ROWS
    assert coverage(lake) == {name: END - HOUR for name in NAMES}

    # --- 2. regular run: the recorded forecast responses, byte for byte, with future hours ---
    api.requests.clear()
    second = invoke(monkeypatch, REGULAR, at=RUN_AT)

    assert second.exit_code == 0, second.stderr
    assert_json_log_lines(second, (END - timedelta(days=3), END))
    payloads = {page["payload"].encode() for page in bronze(lake)}
    assert all(fixture_bytes("forecast", zone) in payloads for zone in NAMES)
    after_regular = silver(lake)
    assert max(start for _, start in after_regular) == END + 47 * HOUR
    assert coverage(lake) == {name: END - HOUR for name in NAMES}

    # --- 3. the same run again: no commit on silver, quarantine or watermarks ---
    unchanged = versions(lake)
    third = invoke(monkeypatch, REGULAR, at=RUN_AT + timedelta(minutes=1))

    assert third.exit_code == 0, third.stderr
    assert versions(lake) == unchanged
    assert silver(lake) == after_regular
    assert len(bronze(lake)) == 15  # bronze appends

    # --- 4. a revised value ---
    def revise(zone: str, body: dict[str, Any]) -> None:
        if zone == "FR":
            set_values(body, REVISED_TIME, 39.5, "temperature_2m")

    api.override = editing(revise)
    fourth = invoke(monkeypatch, REGULAR, at=RUN_AT + timedelta(minutes=2))

    assert fourth.exit_code == 0, fourth.stderr
    after_revision = silver(lake)
    assert after_revision.keys() == after_regular.keys()
    (key,) = [k for k, row in after_revision.items() if row != after_regular[k]]
    assert key == REVISED_ROW
    old, new = after_regular[key], after_revision[key]
    assert (new["temperature_2m"], new["revision_count"]) == (39.5, 1)
    assert new["first_seen_at"] == old["first_seen_at"]

    # --- 5. a zone with no data: a regular run fails at the end ---
    def empty_es(zone: str, body: dict[str, Any]) -> None:
        revise(zone, body)
        if zone == "ES":
            for time in body["hourly"]["time"]:
                set_values(body, time, None)

    api.override = editing(empty_es)
    before = coverage(lake)
    fifth = invoke(monkeypatch, REGULAR, at=RUN_AT + HOUR)

    assert fifth.exit_code == 1
    last = logged(fifth)[-1]
    assert (last["event"], last["error_type"]) == ("ingest openmeteo failed", "NoDataError")
    assert last["error"].endswith("weather_hourly/ES")
    assert coverage(lake) == {name: END if name != "ES" else before["ES"] for name in NAMES}

    # --- 6. the same answer in a backfill: a warning, and recorded ---
    sixth = invoke(monkeypatch, BACKFILL, at=RUN_AT + 2 * HOUR)

    assert sixth.exit_code == 0, sixth.stderr
    warnings = [line for line in logged(sixth) if line["level"] == "warning"]
    assert [(w["dataset"], w["zone"]) for w in warnings] == [("weather_hourly", "ES")]
    recorded = runs(lake)[-1]
    assert counts(recorded)["empty_zones"] == ["ES"]
    assert list(counts(recorded)["skipped_hours"]) == ["ES"]

    # --- 7. before the earliest date: rejected, zero requests ---
    api.requests.clear()
    seventh = invoke(
        monkeypatch,
        [*REGULAR, "--start", "2021-12-31T00:00Z", "--end", "2022-01-02T00:00Z"],
        at=RUN_AT + 3 * HOUR,
    )

    assert seventh.exit_code == 1
    assert api.requests == []
    assert logged(seventh)[-1]["error_type"] == "TooEarlyStartError"

    assert [(r["mode"], r["status"]) for r in runs(lake)] == [
        ("backfill", "succeeded"),
        ("regular", "succeeded"),
        ("regular", "succeeded"),
        ("regular", "succeeded"),
        ("regular", "failed"),
        ("backfill", "succeeded"),
        ("backfill", "failed"),
    ]
