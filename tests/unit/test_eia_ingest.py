"""EIA run orchestration: stream and chunk order, write order, failures (specs/002, T10a).

FR-1, AC-4, AC-13, AC-14, AC-17, AC-18, AC-19, AC-26, AC-27, AC-28; D-25, D-31, D-51.
Local tables under `tmp_path`, mocked HTTP, fake key, fake clocks, no real sleep.
"""

import io
import json
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
import respx
from deltalake.exceptions import CommitFailedError
from eia_ingest_support import (
    FAKE_KEY,
    FIXTURES,
    FUEL,
    INTERCHANGE,
    REGION,
    ROUTES,
    FakeEia,
    FakeTime,
    Record,
    parse_label,
    recorded,
    table_rows,
    table_version,
)
from pydantic import SecretStr

from gridcarbon.config import Settings, load_settings
from gridcarbon.coverage import FutureEndError, GapTooLargeError, MissingCoverageError
from gridcarbon.logging import configure_logging
from gridcarbon.ops import advance_watermarks, pipeline_runs_uri, watermarks_uri
from gridcarbon.quarantine import QuarantineShareError
from gridcarbon.sources.eia import ingest
from gridcarbon.sources.eia.client import EiaClient, EiaError, KeyEchoError
from gridcarbon.sources.eia.planner import FUEL_TYPE, REGION_REALISED
from gridcarbon.sources.eia.planner import INTERCHANGE as INTERCHANGE_STREAM
from gridcarbon.sources.eia.writers import bronze_uri, quarantine_uri, silver_uri
from gridcarbon.windows import TimeWindow

HOUR = timedelta(hours=1)
DAY = timedelta(days=1)
RUN_AT = datetime(2026, 3, 1, 12, 34, 56, tzinfo=UTC)
NOW_HOUR = datetime(2026, 3, 1, 12, tzinfo=UTC)
# One day, so every stream has one chunk of 24 + 72 = 96 hours.
ONE_DAY = TimeWindow(datetime(2026, 2, 10, tzinfo=UTC), datetime(2026, 2, 11, tzinfo=UTC))
EFFECTIVE_START = ONE_DAY.start - 3 * DAY
# Seven days, so every stream has two chunks: 7 days and 3 days.
SEVEN_DAYS = TimeWindow(datetime(2026, 2, 10, tzinfo=UTC), datetime(2026, 2, 17, tzinfo=UTC))
# The window of the recorded fixtures (`docs/sources.md`).
RECORDED = TimeWindow(datetime(2025, 1, 15, 18, tzinfo=UTC), datetime(2025, 1, 15, 21, tzinfo=UTC))


class Clock:
    """`now()` of a run: `start` first, then one second later at every further call."""

    def __init__(self, start: datetime) -> None:
        self.start = start
        self.calls = 0

    def __call__(self) -> datetime:
        self.calls += 1
        return self.start + timedelta(seconds=self.calls - 1)


@pytest.fixture
def settings(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Settings:
    monkeypatch.setenv("GRIDCARBON_STORAGE_URI", str(tmp_path / "lake"))
    return load_settings()


@pytest.fixture
def root(settings: Settings) -> str:
    return settings.require_storage_uri()


@pytest.fixture
def router() -> Iterator[respx.MockRouter]:
    with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        yield router


@pytest.fixture
def eia(router: respx.MockRouter) -> FakeEia:
    return FakeEia(router)


@pytest.fixture
def logs() -> io.StringIO:
    buffer = io.StringIO()
    configure_logging(level="DEBUG", stream=buffer)
    return buffer


Run = Callable[..., None]


@pytest.fixture
def run(root: str, settings: Settings, eia: FakeEia, logs: io.StringIO) -> Run:
    def start(
        requested: TimeWindow | None = ONE_DAY,
        *,
        run_id: str = "run-1",
        at: datetime = RUN_AT,
        **kwargs: Any,  # noqa: ANN401  # passed through to `run_ingest`
    ) -> None:
        time = FakeTime()
        ingest.run_ingest(
            root,
            settings,
            SecretStr(FAKE_KEY),
            run_id=run_id,
            requested=requested,
            now=Clock(at),
            clock=time.clock,
            sleep=time.sleep,
            **kwargs,
        )

    return start


def run_row(root: str, run_id: str = "run-1") -> Record:
    (row,) = [r for r in table_rows(pipeline_runs_uri(root)) if r["run_id"] == run_id]
    return row


def counts_of(row: Record) -> dict[str, dict[str, int]]:
    counts: dict[str, dict[str, int]] = json.loads(str(row["route_counts"]))
    return counts


def coverage(root: str) -> dict[tuple[str, str], object]:
    return {
        (str(r["route"]), str(r["respondent"])): r["covered_through"]
        for r in table_rows(watermarks_uri(root))
    }


def all_pairs(covered_through: datetime) -> dict[tuple[str, str], object]:
    return {(route, r): covered_through for route in ROUTES for r in ("CISO", "ERCO")}


def seed_coverage(root: str, settings: Settings, covered_through: datetime) -> None:
    for stream in (REGION_REALISED, FUEL_TYPE, INTERCHANGE_STREAM):
        advance_watermarks(
            root,
            settings,
            source="eia",
            stream=stream,
            respondents=("CISO", "ERCO"),
            chunk=TimeWindow(covered_through, covered_through + HOUR),
            run_id="seed",
            updated_at=RUN_AT - DAY,
        )


def lines(logs: io.StringIO) -> list[dict[str, Any]]:
    return [json.loads(line) for line in logs.getvalue().splitlines()]


def requested_streams(eia: FakeEia) -> list[tuple[str, bool]]:
    return [(route, forecast) for route, forecast, _ in eia.requests]


STREAM_ORDER = [(REGION, False), (REGION, True), (FUEL, False), (INTERCHANGE, False)]


# --- happy paths -----------------------------------------------------------------------------


def test_a_backfill_of_the_recorded_window_is_ingested(root: str, eia: FakeEia, run: Run) -> None:
    eia.serve = recorded

    run(RECORDED)

    assert requested_streams(eia) == STREAM_ORDER
    # AC-2: the 72 h before the window are requested too, as labels.
    assert {(r.url.params["start"], r.url.params["end"]) for _, _, r in eia.requests} == {
        ("2025-01-12T19", "2025-01-15T21")
    }
    assert len(table_rows(silver_uri(root, REGION))) == 12 + 6
    assert len(table_rows(silver_uri(root, FUEL))) == 51
    assert len(table_rows(silver_uri(root, INTERCHANGE))) == 39
    assert coverage(root) == all_pairs(RECORDED.end - HOUR)

    row = run_row(root)
    assert (row["status"], row["mode"], row["source"], row["command"]) == (
        "succeeded",
        "backfill",
        "eia",
        "ingest eia",
    )
    assert (row["requested_start"], row["requested_end"]) == (RECORDED.start, RECORDED.end)
    assert (row["effective_start"], row["effective_end"]) == (
        RECORDED.start - 3 * DAY,
        RECORDED.end,
    )
    assert row["error_summary"] is None
    assert counts_of(row)["region-data:forecast"] == {
        "chunks": 1,
        "pages": 1,
        "rows_fetched": 6,
        "inserted": 6,
        "updated": 0,
        "quarantined": 0,
    }


def test_a_multi_page_response_stores_every_row_once(root: str, eia: FakeEia, run: Run) -> None:
    def paged(route: str, forecast: bool, request: httpx.Request) -> bytes:
        offset = int(request.url.params["offset"])
        if route != REGION:  # recorded pages of 10 rows
            name = f"{route.replace('-', '_')}_paged_p{offset // 10 + 1}.json"
            return (FIXTURES / name).read_bytes()
        body = json.loads(recorded(route, forecast, request))
        body["response"]["data"] = body["response"]["data"][offset : offset + 10]
        return json.dumps(body).encode()

    eia.serve = paged

    run(RECORDED, page_length=10)

    offsets = [int(r.url.params["offset"]) for route, _, r in eia.requests if route == FUEL]
    assert offsets == [0, 10, 20, 30, 40, 50]
    assert len(table_rows(silver_uri(root, REGION))) == 12 + 6
    assert len(table_rows(silver_uri(root, FUEL))) == 51
    assert len(table_rows(silver_uri(root, INTERCHANGE))) == 39
    bronze = table_rows(bronze_uri(root, FUEL))
    assert sorted(int(str(r["page_offset"])) for r in bronze) == offsets
    # Bronze records the page length that was really used.
    assert all(["length", "10"] in json.loads(str(r["params"])) for r in bronze)
    assert counts_of(run_row(root))[FUEL]["pages"] == 6


def test_a_regular_run_follows_coverage_and_asks_for_the_forecast(
    root: str, eia: FakeEia, run: Run
) -> None:
    run(ONE_DAY, run_id="backfill")
    eia.requests.clear()
    later = ONE_DAY.end + 2 * HOUR + timedelta(minutes=5)
    end = ONE_DAY.end + 2 * HOUR

    run(None, run_id="regular", at=later)

    # Coverage ends 2 h before `end`, so the window is the 72 h re-pull (D-29).
    labels = {
        (route, forecast): (r.url.params["start"], r.url.params["end"])
        for route, forecast, r in eia.requests
    }
    start = end - 3 * DAY
    assert labels[(REGION, False)] == labels[(FUEL, False)] == labels[(INTERCHANGE, False)]
    assert parse_label(labels[(REGION, False)][0]) == start + HOUR
    assert parse_label(labels[(REGION, False)][1]) == end
    assert parse_label(labels[(REGION, True)][1]) == end + 3 * DAY
    assert coverage(root) == all_pairs(end - HOUR)
    forecasts = [r for r in table_rows(silver_uri(root, REGION)) if r["is_forecast"]]
    assert max(r["period_start_utc"] for r in forecasts) == end + 3 * DAY - HOUR  # type: ignore[type-var]
    row = run_row(root, "regular")
    assert (row["status"], row["mode"]) == ("succeeded", "regular")
    assert row["requested_start"] is None
    assert (row["effective_start"], row["effective_end"]) == (start, end)


def test_the_run_time_stamps_every_table_and_the_end_is_read_again(root: str, run: Run) -> None:
    run()

    silver = table_rows(silver_uri(root, FUEL))
    assert {r["first_seen_at"] for r in silver} == {RUN_AT}
    assert {r["last_updated_at"] for r in silver} == {RUN_AT}
    assert {r["updated_at"] for r in table_rows(watermarks_uri(root))} == {RUN_AT}
    row = run_row(root)
    assert row["started_at"] == RUN_AT
    assert row["finished_at"] > RUN_AT  # type: ignore[operator]


def test_one_client_serves_the_whole_run_and_throttles_every_request(
    monkeypatch: pytest.MonkeyPatch, root: str, settings: Settings, eia: FakeEia
) -> None:
    clients: list[EiaClient] = []

    class CountedClient(EiaClient):
        def __init__(self, *args: Any, **kwargs: Any) -> None:  # noqa: ANN401
            super().__init__(*args, **kwargs)
            clients.append(self)

    monkeypatch.setattr(ingest, "EiaClient", CountedClient)
    time = FakeTime()

    ingest.run_ingest(
        root,
        settings,
        SecretStr(FAKE_KEY),
        run_id="run-1",
        requested=SEVEN_DAYS,
        now=Clock(RUN_AT),
        clock=time.clock,
        sleep=time.sleep,
    )

    assert len(clients) == 1  # D-25
    assert len(eia.requests) == 8
    assert time.sleeps == [1.0] * 7
    # Streams in order, each with its chunks oldest first.
    assert requested_streams(eia) == [stream for stream in STREAM_ORDER for _ in range(2)]
    starts = [r.url.params["start"] for route, f, r in eia.requests if (route, f) == (FUEL, False)]
    assert starts == sorted(starts)


def test_rerunning_a_window_changes_nothing_but_bronze_and_runs(
    root: str, eia: FakeEia, run: Run
) -> None:
    def one_invalid(route: str, forecast: bool, number: int, rows: list[Record]) -> None:
        rows[0]["value"] = "not a number"

    eia.mutate = one_invalid
    run(run_id="first")
    tables = [silver_uri(root, r) for r in ROUTES] + [quarantine_uri(root, r) for r in ROUTES]
    tables.append(watermarks_uri(root))
    versions = [table_version(uri) for uri in tables]
    contents = [table_rows(uri) for uri in tables]

    run(run_id="second", at=RUN_AT + HOUR)

    assert [table_version(uri) for uri in tables] == versions
    assert [table_rows(uri) for uri in tables] == contents
    assert len(table_rows(bronze_uri(root, FUEL))) == 2
    second = counts_of(run_row(root, "second"))
    assert (second[FUEL]["inserted"], second[FUEL]["updated"]) == (0, 0)
    assert second[FUEL]["quarantined"] == 1  # seen again, not inserted again


def test_the_run_is_recorded_as_running_before_the_first_request(
    root: str, eia: FakeEia, run: Run
) -> None:
    seen: list[object] = []

    def look(route: str, forecast: bool, number: int, request: httpx.Request) -> None:
        seen.append(run_row(root)["status"])

    eia.override = look

    run()

    assert seen == ["running"] * 4
    assert run_row(root)["status"] == "succeeded"


# --- write order and failures ----------------------------------------------------------------

STEPS = (
    "fetch_chunk",
    "append_bronze",
    "parse_chunk",
    "merge_quarantine",
    "check_quarantine_share",
    "merge_silver",
    "advance_watermarks",
)


def spy_on_steps(monkeypatch: pytest.MonkeyPatch, calls: list[str], fail_at: str | None) -> None:
    """Record each step in `calls`; the step `fail_at` raises instead of running."""

    def wrap(name: str, real: Callable[..., Any]) -> Callable[..., Any]:
        def spy(*args: Any, **kwargs: Any) -> Any:  # noqa: ANN401  # any step's signature
            calls.append(name)
            if name == fail_at:
                raise CommitFailedError(f"injected {FAKE_KEY}")
            return real(*args, **kwargs)

        return spy

    monkeypatch.setattr(EiaClient, "fetch_chunk", wrap("fetch_chunk", EiaClient.fetch_chunk))
    for name in STEPS[1:]:
        monkeypatch.setattr(ingest, name, wrap(name, getattr(ingest, name)))


def one_invalid_row(route: str, forecast: bool, number: int, rows: list[Record]) -> None:
    rows[0]["value"] = "x"


def test_the_write_order_of_every_chunk(
    monkeypatch: pytest.MonkeyPatch, eia: FakeEia, run: Run
) -> None:
    calls: list[str] = []
    spy_on_steps(monkeypatch, calls, fail_at=None)
    eia.mutate = one_invalid_row

    run()

    assert calls == list(STEPS) * 4


@pytest.mark.parametrize(
    ("step", "bronze", "quarantine", "silver"),
    [
        ("fetch_chunk", 0, 0, 0),
        ("append_bronze", 0, 0, 0),
        ("parse_chunk", 1, 0, 0),
        ("merge_quarantine", 1, 0, 0),
        ("check_quarantine_share", 1, 1, 0),
        ("merge_silver", 1, 1, 0),
        ("advance_watermarks", 1, 1, 383),
    ],
)
def test_a_failing_step_stops_the_run_before_every_later_step(
    monkeypatch: pytest.MonkeyPatch,
    root: str,
    settings: Settings,
    eia: FakeEia,
    run: Run,
    logs: io.StringIO,
    step: str,
    bronze: int,
    quarantine: int,
    silver: int,
) -> None:
    seed_coverage(root, settings, EFFECTIVE_START - HOUR)
    calls: list[str] = []
    spy_on_steps(monkeypatch, calls, fail_at=step)
    eia.mutate = one_invalid_row

    with pytest.raises(CommitFailedError):
        run()

    assert calls == list(STEPS[: STEPS.index(step) + 1])
    assert len(table_rows(bronze_uri(root, REGION))) == bronze
    assert len(table_rows(quarantine_uri(root, REGION))) == quarantine
    assert len(table_rows(silver_uri(root, REGION))) == silver
    assert coverage(root) == all_pairs(EFFECTIVE_START - HOUR)
    assert len(eia.requests) == (0 if step == "fetch_chunk" else 1)
    row = run_row(root)
    assert row["status"] == "failed"
    assert row["finished_at"] is not None
    assert row["error_summary"] == (
        "run failed: CommitFailedError; stream region-data; "
        "chunk [2026-02-07T00:00:00+00:00, 2026-02-11T00:00:00+00:00)"
    )
    assert counts_of(row)[REGION]["chunks"] == 0
    assert FAKE_KEY not in logs.getvalue()


def test_an_unexpected_parser_error_leaves_the_raw_pages_in_bronze(
    monkeypatch: pytest.MonkeyPatch, root: str, settings: Settings, eia: FakeEia, run: Run
) -> None:
    def crash(*args: object) -> None:
        raise RecursionError("parser bug")

    seed_coverage(root, settings, EFFECTIVE_START - HOUR)
    monkeypatch.setattr(ingest, "parse_chunk", crash)

    with pytest.raises(RecursionError):
        run(page_length=100)

    bronze = table_rows(bronze_uri(root, REGION))
    assert sorted(int(str(r["page_offset"])) for r in bronze) == [0, 100, 200, 300]
    assert table_version(quarantine_uri(root, REGION)) is None
    assert table_version(silver_uri(root, REGION)) is None
    assert coverage(root) == all_pairs(EFFECTIVE_START - HOUR)
    row = run_row(root)
    assert row["status"] == "failed"
    assert str(row["error_summary"]).startswith("run failed: RecursionError; stream region-data")
    assert counts_of(row)[REGION]["pages"] == 4
    assert counts_of(row)[REGION]["rows_fetched"] == 0


def test_a_failed_page_writes_nothing_from_its_chunk(root: str, eia: FakeEia, run: Run) -> None:
    def second_page_fails(
        route: str, forecast: bool, number: int, request: httpx.Request
    ) -> httpx.Response | None:
        return httpx.Response(400) if route == FUEL and number == 2 else None

    eia.override = second_page_fails

    with pytest.raises(EiaError):
        run(page_length=100)

    assert table_version(bronze_uri(root, FUEL)) is None
    assert table_version(silver_uri(root, FUEL)) is None
    assert coverage(root) == {
        (REGION, "CISO"): ONE_DAY.end - HOUR,
        (REGION, "ERCO"): ONE_DAY.end - HOUR,
    }
    assert table_version(bronze_uri(root, INTERCHANGE)) is None
    row = run_row(root)
    assert str(row["error_summary"]).endswith("; status 400")
    assert counts_of(row)[REGION]["chunks"] == 1
    assert counts_of(row)[FUEL] == dict.fromkeys(counts_of(row)[FUEL], 0)


def test_an_invalid_envelope_writes_nothing_from_its_chunk(
    root: str, eia: FakeEia, run: Run
) -> None:
    eia.override = lambda route, forecast, number, request: httpx.Response(200, content=b"{}")

    with pytest.raises(EiaError):
        run()

    assert table_version(bronze_uri(root, REGION)) is None
    assert table_version(watermarks_uri(root)) is None
    assert run_row(root)["status"] == "failed"


def test_an_echoed_key_in_chunk_two_keeps_chunk_one_only(
    root: str, eia: FakeEia, run: Run, logs: io.StringIO
) -> None:
    def echo(
        route: str, forecast: bool, number: int, request: httpx.Request
    ) -> httpx.Response | None:
        if number != 2:
            return None
        return httpx.Response(200, content=f'{{"request":"{FAKE_KEY}"}}'.encode())

    eia.override = echo

    with pytest.raises(KeyEchoError):
        run(SEVEN_DAYS)

    first_end = SEVEN_DAYS.start - 3 * DAY + 7 * DAY
    assert requested_streams(eia) == [(REGION, False)] * 2
    assert len(table_rows(bronze_uri(root, REGION))) == 1
    silver = table_rows(silver_uri(root, REGION))
    assert max(r["period_start_utc"] for r in silver) == first_end - HOUR  # type: ignore[type-var]
    assert coverage(root) == {
        (REGION, "CISO"): first_end - HOUR,
        (REGION, "ERCO"): first_end - HOUR,
    }
    assert table_version(bronze_uri(root, FUEL)) is None
    assert run_row(root)["status"] == "failed"
    assert counts_of(run_row(root))[REGION]["chunks"] == 1
    assert FAKE_KEY not in logs.getvalue()
    assert FAKE_KEY not in str(table_rows(bronze_uri(root, REGION)))
    assert FAKE_KEY not in str(table_rows(pipeline_runs_uri(root)))


# 96 hours * 2 respondents * (D, NG) = 384 region rows: 19 are below 5%, 20 above.
@pytest.mark.parametrize(("invalid", "passes"), [(19, True), (20, False)])
def test_the_quarantine_share_guard(
    root: str,
    settings: Settings,
    eia: FakeEia,
    run: Run,
    logs: io.StringIO,
    invalid: int,
    passes: bool,
) -> None:
    def break_rows(route: str, forecast: bool, number: int, rows: list[Record]) -> None:
        if route == REGION and not forecast:
            for row in rows[:invalid]:
                row["value"] = "x"

    seed_coverage(root, settings, EFFECTIVE_START - HOUR)
    eia.mutate = break_rows

    if passes:
        run()
    else:
        with pytest.raises(QuarantineShareError):
            run()

    assert len(table_rows(bronze_uri(root, REGION))) >= 1
    assert len(table_rows(quarantine_uri(root, REGION))) == invalid
    if passes:
        assert coverage(root) == all_pairs(ONE_DAY.end - HOUR)
        assert run_row(root)["status"] == "succeeded"
        return
    assert table_version(silver_uri(root, REGION)) is None
    assert coverage(root) == all_pairs(EFFECTIVE_START - HOUR)
    assert requested_streams(eia) == [(REGION, False)]
    assert run_row(root)["status"] == "failed"
    assert counts_of(run_row(root))[REGION]["quarantined"] == 20
    (failure,) = [line for line in lines(logs) if line["event"] == "ingest run failed"]
    assert failure["error"] == (
        "region-data: 20 of 384 records read were quarantined (5.2%), above the 5% limit"
    )
    assert failure["route"] == REGION


def test_a_failure_to_record_the_failed_run_keeps_the_first_error(
    monkeypatch: pytest.MonkeyPatch, eia: FakeEia, run: Run, logs: io.StringIO
) -> None:
    def broken(*args: object) -> None:
        raise OSError(f"disk {FAKE_KEY}")

    monkeypatch.setattr(ingest, "record_run", broken)

    with pytest.raises(OSError, match="disk"):
        run()

    assert eia.requests == []  # `running` could not be written: nothing is requested
    events = [line["event"] for line in lines(logs)]
    assert events == ["could not record the failed run", "ingest run failed"]
    assert FAKE_KEY not in logs.getvalue()


# --- duplicates, nulls and disjoint coverage through the whole run ----------------------------


def test_conflicting_duplicates_are_quarantined_and_nulls_reach_silver_as_null(
    root: str, eia: FakeEia, run: Run
) -> None:
    def conflict_and_null(route: str, forecast: bool, number: int, rows: list[Record]) -> None:
        if route == FUEL:
            rows[1]["value"] = None
            rows.append({**rows[0], "value": "999999"})  # same key as rows[0], other value

    eia.mutate = conflict_and_null
    run(run_id="first")

    quarantined = table_rows(quarantine_uri(root, FUEL))
    assert [r["reason"] for r in quarantined] == ["conflicting_duplicate"] * 2
    records = [json.loads(str(r["record"])) for r in quarantined]
    assert "999999" in {r["value"] for r in records}
    assert len({r["value"] for r in records}) == 2
    assert {(r["period"], r["respondent"], r["fueltype"]) for r in records} == {
        ("2026-02-07T01", "CISO", "NG")
    }
    silver = {
        (r["respondent"], r["fueltype"], r["period_start_utc"]): r["value"]
        for r in table_rows(silver_uri(root, FUEL))
    }
    assert len(silver) == 96 * 4 - 1
    assert ("CISO", "NG", EFFECTIVE_START) not in silver
    assert silver[("CISO", "SUN", EFFECTIVE_START)] is None
    assert [key for key, value in silver.items() if value is None] == [
        ("CISO", "SUN", EFFECTIVE_START)
    ]
    assert run_row(root, "first")["status"] == "succeeded"  # 2 of 385: under D-51

    # Bronze and `pipeline_runs` gain a commit on every run; these tables must not.
    tables = [silver_uri(root, r) for r in ROUTES]
    tables += [quarantine_uri(root, FUEL), watermarks_uri(root)]
    versions = [table_version(uri) for uri in tables]

    run(run_id="second", at=RUN_AT + HOUR)

    assert table_rows(quarantine_uri(root, FUEL)) == quarantined
    assert [table_version(uri) for uri in tables] == versions
    assert run_row(root, "second")["status"] == "succeeded"


def test_a_disjoint_backfill_writes_the_data_and_leaves_the_watermarks(
    root: str, settings: Settings, eia: FakeEia, run: Run, logs: io.StringIO
) -> None:
    # One hour is missing between the watermark and the backfill's effective start.
    covered_through = EFFECTIVE_START - 2 * HOUR
    seed_coverage(root, settings, covered_through)
    version = table_version(watermarks_uri(root))
    eia.mutate = one_invalid_row  # one per stream, so each route has a quarantine row

    run()

    for route, quarantined, merged in (
        (REGION, 2, 383 + 191),  # realised and forecast
        (FUEL, 1, 383),
        (INTERCHANGE, 1, 191),
    ):
        assert table_rows(bronze_uri(root, route))
        assert len(table_rows(quarantine_uri(root, route))) == quarantined
        assert len(table_rows(silver_uri(root, route))) == merged
    assert coverage(root) == all_pairs(covered_through)
    assert table_version(watermarks_uri(root)) == version
    warnings = [line for line in lines(logs) if line["level"] == "warning"]
    assert {line["event"] for line in warnings} == {"disjoint chunk, coverage watermark unchanged"}
    assert sorted((line["route"], line["respondent"]) for line in warnings) == sorted(
        all_pairs(covered_through)
    )
    for line in warnings:
        assert line["covered_through"] == covered_through.isoformat()
        assert line["chunk_start"] == EFFECTIVE_START.isoformat()
    assert run_row(root)["status"] == "succeeded"


# --- planning: errors before any request ------------------------------------------------------


@pytest.mark.parametrize(
    ("covered_through", "requested", "error"),
    [
        pytest.param(None, None, MissingCoverageError, id="AC-13 no coverage"),
        pytest.param(NOW_HOUR - 8 * DAY, None, GapTooLargeError, id="AC-14 gap"),
        pytest.param(
            None,
            TimeWindow(NOW_HOUR - DAY, NOW_HOUR + HOUR),
            FutureEndError,
            id="AC-27 future end",
        ),
    ],
)
def test_a_planning_error_makes_no_request_and_writes_no_data(
    root: str,
    settings: Settings,
    eia: FakeEia,
    run: Run,
    logs: io.StringIO,
    covered_through: datetime | None,
    requested: TimeWindow | None,
    error: type[Exception],
) -> None:
    if covered_through is not None:
        seed_coverage(root, settings, covered_through)
    before = table_version(watermarks_uri(root))

    with pytest.raises(error):
        run(requested)

    assert eia.requests == []
    assert table_version(watermarks_uri(root)) == before
    for route in ROUTES:
        for uri in (bronze_uri, quarantine_uri, silver_uri):
            assert table_version(uri(root, route)) is None
    row = run_row(root)
    assert row["status"] == "failed"
    assert row["effective_start"] is None
    assert row["error_summary"] == f"run failed: {error.__name__}"
    (failure,) = lines(logs)
    assert failure["error_type"] == error.__name__
    assert failure["error"]  # a clear message, built by the planner


# --- logs ------------------------------------------------------------------------------------


def test_every_line_of_a_backfill_carries_the_run_and_window_fields(
    run: Run, logs: io.StringIO
) -> None:
    run()

    logged = lines(logs)
    assert [line["event"] for line in logged] == [
        "ingest run planned",
        *["chunk ingested"] * 4,
        "ingest run succeeded",
    ]
    for line in logged:
        assert line["run_id"] == "run-1"
        assert line["source"] == "eia"
        assert line["window_start"] == "2026-02-07T00:00:00+00:00"
        assert line["window_end"] == "2026-02-11T00:00:00+00:00"
        assert line["requested_start"] == "2026-02-10T00:00:00+00:00"
        assert line["requested_end"] == "2026-02-11T00:00:00+00:00"
    assert "api.eia.gov" not in logs.getvalue()
    assert FAKE_KEY not in logs.getvalue()
