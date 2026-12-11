"""Coverage watermarks on local (`file://`) tables (specs/002 T9a).

FR-11, AC-7 (the watermark half), AC-21 (partial: Azurite is in tests/integration), AC-26
(partial: that a failed silver `MERGE` does not advance is the run order, T10a).
"""

import json
from collections.abc import MutableMapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from deltalake import DeltaTable
from deltalake.exceptions import CommitFailedError
from structlog.testing import capture_logs

from gridcarbon import ops
from gridcarbon.config import Settings, load_settings
from gridcarbon.coverage import AdvanceOutcome, CoverageAdvance, Stream
from gridcarbon.delta_io import read_rows
from gridcarbon.ops import OPS_COMMIT_ATTEMPTS, advance_watermarks, read_coverage, watermarks_uri
from gridcarbon.sources.eia.client import Page
from gridcarbon.sources.eia.config import RESPONDENTS, ROUTES
from gridcarbon.sources.eia.parser import parse_chunk
from gridcarbon.sources.eia.planner import (
    FUEL_TYPE,
    INTERCHANGE,
    REGION_FORECAST,
    REGION_REALISED,
    chunk,
    plan,
)
from gridcarbon.sources.eia.writers import merge_silver, open_silver, silver_uri
from gridcarbon.windows import TimeWindow

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "eia"
HOUR = timedelta(hours=1)
START = datetime(2026, 12, 1, tzinfo=UTC)
FIRST_RUN = datetime(2026, 12, 9, 10, 0, 0, 123456, tzinfo=UTC)
SECOND_RUN = FIRST_RUN + HOUR
ADVANCED = AdvanceOutcome.ADVANCED
UNCHANGED = AdvanceOutcome.UNCHANGED
DISJOINT = AdvanceOutcome.DISJOINT


@pytest.fixture
def settings(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Settings:
    monkeypatch.setenv("GRIDCARBON_STORAGE_URI", str(tmp_path / "lake"))
    return load_settings()


@pytest.fixture
def root(settings: Settings) -> str:
    return settings.require_storage_uri()


def hours(first: int, end: int) -> TimeWindow:
    """`[START + first h, START + end h)`."""
    return TimeWindow(START + first * HOUR, START + end * HOUR)


def run(
    root: str,
    settings: Settings,
    window: TimeWindow,
    *,
    stream: Stream = REGION_REALISED,
    respondents: tuple[str, ...] = RESPONDENTS,
    run_id: str = "run-1",
    at: datetime = FIRST_RUN,
    source: str = "eia",
) -> dict[str, CoverageAdvance]:
    return advance_watermarks(
        root,
        settings,
        source=source,
        stream=stream,
        respondents=respondents,
        chunk=window,
        run_id=run_id,
        updated_at=at,
    )


def rows(root: str) -> dict[tuple[object, object], dict[str, object]]:
    stored = read_rows(DeltaTable(watermarks_uri(root)))
    return {(row["route"], row["respondent"]): row for row in stored}


def version(root: str) -> int:
    return DeltaTable(watermarks_uri(root)).version()


def outcomes(decisions: dict[str, CoverageAdvance]) -> dict[str, AdvanceOutcome]:
    return {respondent: decision.outcome for respondent, decision in decisions.items()}


def warnings_of(logs: list[MutableMapping[str, Any]]) -> list[MutableMapping[str, Any]]:
    # `Any`: the element type of `capture_logs`.
    return [line for line in logs if line["log_level"] == "warning"]


def test_the_first_chunk_sets_one_watermark_per_respondent(root: str, settings: Settings) -> None:
    decisions = run(root, settings, hours(0, 24))

    assert outcomes(decisions) == {"CISO": ADVANCED, "ERCO": ADVANCED}
    stored = rows(root)
    assert set(stored) == {("region-data", "CISO"), ("region-data", "ERCO")}
    assert stored[("region-data", "CISO")] == {
        "source": "eia",
        "route": "region-data",
        "respondent": "CISO",
        "covered_through": START + 23 * HOUR,
        "updated_at": FIRST_RUN,
        "run_id": "run-1",
    }
    assert version(root) == 1  # one commit for all respondents


def test_a_contiguous_chunk_advances(root: str, settings: Settings) -> None:
    run(root, settings, hours(0, 24))

    # Starts at `covered_through + 1h`: the last start that is still contiguous.
    decisions = run(root, settings, hours(24, 48), run_id="run-2", at=SECOND_RUN)

    assert outcomes(decisions) == {"CISO": ADVANCED, "ERCO": ADVANCED}
    row = rows(root)[("region-data", "ERCO")]
    assert (row["covered_through"], row["updated_at"], row["run_id"]) == (
        START + 47 * HOUR,
        SECOND_RUN,
        "run-2",
    )


def test_a_disjoint_backfill_warns_with_both_values_and_does_not_advance(
    root: str, settings: Settings
) -> None:
    run(root, settings, hours(0, 24))
    before = rows(root)

    with capture_logs() as logs:
        # One hour missing between the watermark (23) and the chunk start (25).
        decisions = run(root, settings, hours(25, 48), run_id="run-2", at=SECOND_RUN)

    assert outcomes(decisions) == {"CISO": DISJOINT, "ERCO": DISJOINT}
    assert rows(root) == before
    assert version(root) == 1
    assert [
        (w["route"], w["respondent"], w["covered_through"], w["chunk_start"])
        for w in warnings_of(logs)
    ] == [
        ("region-data", name, (START + 23 * HOUR).isoformat(), (START + 25 * HOUR).isoformat())
        for name in RESPONDENTS
    ]


@pytest.mark.parametrize("window", [hours(0, 12), hours(0, 24), hours(12, 24)])
def test_an_older_or_repeated_chunk_never_regresses_and_writes_nothing(
    root: str, settings: Settings, window: TimeWindow
) -> None:
    run(root, settings, hours(0, 24))
    before = rows(root)

    with capture_logs() as logs:
        decisions = run(root, settings, window, run_id="run-2", at=SECOND_RUN)

    assert outcomes(decisions) == {"CISO": UNCHANGED, "ERCO": UNCHANGED}
    assert rows(root) == before  # `updated_at` and `run_id` included
    assert version(root) == 1
    assert warnings_of(logs) == []


def test_the_merge_itself_refuses_to_move_backwards(
    root: str, settings: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The `MERGE` condition holds even if the rule in Python were wrong."""
    run(root, settings, hours(0, 48))
    before = rows(root)
    older = CoverageAdvance(ADVANCED, START)
    monkeypatch.setattr(ops, "advance", lambda window, current: older)

    run(root, settings, hours(0, 1), run_id="run-2", at=SECOND_RUN)

    assert rows(root) == before


def test_the_chunks_of_one_run_advance_to_the_end_of_the_window(
    root: str, settings: Settings
) -> None:
    run(root, settings, hours(0, 24))
    window = hours(24, 24 + 20 * 24)  # 20 days: three chunks
    chunks = chunk(window)

    for part in chunks:
        assert set(outcomes(run(root, settings, part)).values()) == {ADVANCED}

    assert len(chunks) == 3
    assert rows(root)[("region-data", "CISO")]["covered_through"] == window.end - HOUR


def test_each_respondent_is_decided_on_its_own(root: str, settings: Settings) -> None:
    run(root, settings, hours(0, 24), respondents=("CISO",))

    decisions = run(root, settings, hours(48, 72), at=SECOND_RUN)

    assert outcomes(decisions) == {"CISO": DISJOINT, "ERCO": ADVANCED}
    assert rows(root)[("region-data", "CISO")]["covered_through"] == START + 23 * HOUR
    assert rows(root)[("region-data", "ERCO")]["covered_through"] == START + 71 * HOUR


def test_routes_and_sources_have_their_own_watermarks(root: str, settings: Settings) -> None:
    run(root, settings, hours(0, 24))
    run(root, settings, hours(0, 48), stream=FUEL_TYPE)
    run(root, settings, hours(0, 72), source="other")

    coverage = read_coverage(root, settings, "eia")

    assert coverage == {
        ("region-data", "CISO"): START + 23 * HOUR,
        ("region-data", "ERCO"): START + 23 * HOUR,
        ("fuel-type-data", "CISO"): START + 47 * HOUR,
        ("fuel-type-data", "ERCO"): START + 47 * HOUR,
    }


@pytest.mark.parametrize("records", ["all null", "none"])
def test_a_chunk_without_values_still_advances(root: str, settings: Settings, records: str) -> None:
    """D-38: coverage, not values."""
    route = "region-data"
    body = json.loads((FIXTURES / "region_data_realised_p1.json").read_bytes())
    data = body["response"]["data"]
    body["response"]["data"] = (
        [{**record, "value": None} for record in data] if records == "all null" else []
    )
    body["response"]["total"] = str(len(body["response"]["data"]))
    parsed = parse_chunk(route, [Page(0, json.dumps(body).encode())])
    merge_silver(open_silver(root, route, settings), route, parsed.silver, "run-1", FIRST_RUN)
    assert all(row["value"] is None for row in read_rows(DeltaTable(silver_uri(root, route))))

    decisions = run(root, settings, hours(0, 24))

    assert outcomes(decisions) == {"CISO": ADVANCED, "ERCO": ADVANCED}


def test_the_forecast_stream_creates_no_watermark(root: str, settings: Settings) -> None:
    assert run(root, settings, hours(0, 24), stream=REGION_FORECAST) == {}
    assert not DeltaTable.is_deltatable(watermarks_uri(root))


def test_the_forecast_stream_changes_no_watermark(root: str, settings: Settings) -> None:
    run(root, settings, hours(0, 24))
    before = rows(root)

    run(root, settings, hours(24, 96), stream=REGION_FORECAST, at=SECOND_RUN)

    assert rows(root) == before
    assert version(root) == 1


def test_coverage_of_a_new_lake_is_empty_and_creates_nothing(root: str, settings: Settings) -> None:
    assert read_coverage(root, settings, "eia") == {}
    assert not DeltaTable.is_deltatable(watermarks_uri(root))


def test_stored_coverage_plans_a_regular_run(root: str, settings: Settings) -> None:
    for stream in (REGION_REALISED, FUEL_TYPE, INTERCHANGE):
        run(root, settings, hours(0, 240), stream=stream)

    coverage = read_coverage(root, settings, "eia")
    planned = plan(None, START + 250 * HOUR, coverage)

    assert set(coverage) == {(route, name) for route in ROUTES for name in RESPONDENTS}
    assert planned.effective == hours(250 - 72, 250)


def test_a_concurrent_newer_value_forces_a_reread_and_is_kept(
    root: str, settings: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    """AC-21: another run advances between our read and our `MERGE`."""
    run(root, settings, hours(0, 24))
    reads: list[int] = []

    def read_then_lose_the_race(table: DeltaTable) -> list[dict[str, object]]:
        found = read_rows(table)
        reads.append(table.version())
        if len(reads) == 1:
            run(root, settings, hours(24, 96), run_id="other", at=SECOND_RUN)
        return found

    monkeypatch.setattr(ops, "read_rows", read_then_lose_the_race)

    decisions = run(root, settings, hours(24, 48), run_id="loser")

    # Our read at version 1, the other run's own read, then our reread at version 2.
    assert reads == [1, 1, 2]
    assert outcomes(decisions) == {"CISO": UNCHANGED, "ERCO": UNCHANGED}
    row = rows(root)[("region-data", "CISO")]
    assert (row["covered_through"], row["run_id"]) == (START + 95 * HOUR, "other")


@pytest.mark.parametrize("other_rows", [False, True], ids=["empty table", "other rows"])
def test_a_concurrent_first_watermark_is_not_duplicated(
    root: str, settings: Settings, monkeypatch: pytest.MonkeyPatch, other_rows: bool
) -> None:
    """Both runs insert a new key: delta-rs must reject the stale insert."""
    if other_rows:
        run(root, settings, hours(0, 24), stream=FUEL_TYPE)
    reads: list[int] = []

    def read_then_lose_the_race(table: DeltaTable) -> list[dict[str, object]]:
        found = read_rows(table)
        reads.append(table.version())
        if len(reads) == 1:
            run(root, settings, hours(0, 48), run_id="other")
        return found

    monkeypatch.setattr(ops, "read_rows", read_then_lose_the_race)

    decisions = run(root, settings, hours(0, 24), run_id="loser")

    assert len(reads) == 3
    assert outcomes(decisions) == {"CISO": UNCHANGED, "ERCO": UNCHANGED}
    stored = read_rows(DeltaTable(watermarks_uri(root)))
    region = [row for row in stored if row["route"] == "region-data"]
    assert sorted((str(row["respondent"]), str(row["run_id"])) for row in region) == [
        ("CISO", "other"),
        ("ERCO", "other"),
    ]


def test_conflicts_on_every_attempt_propagate(
    root: str, settings: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    attempts: list[None] = []

    def always_conflicts(*args: object) -> None:
        attempts.append(None)
        raise CommitFailedError("simulated")

    monkeypatch.setattr(ops, "merge", always_conflicts)

    with pytest.raises(CommitFailedError):
        run(root, settings, hours(0, 24))

    assert len(attempts) == OPS_COMMIT_ATTEMPTS
    assert read_coverage(root, settings, "eia") == {}


def test_a_naive_update_time_is_refused(root: str, settings: Settings) -> None:
    with pytest.raises(ValueError, match="updated_at"):
        run(root, settings, hours(0, 24), at=datetime(2026, 12, 9))  # noqa: DTZ001 - naive on purpose
    assert not DeltaTable.is_deltatable(watermarks_uri(root))
