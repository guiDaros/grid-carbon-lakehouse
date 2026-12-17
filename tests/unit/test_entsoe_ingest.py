"""ENTSO-E run orchestration: order, write order, failures, coverage, reruns (specs/003, T7a, T7b).

FR-5, FR-6, FR-12, FR-14, FR-15, FR-17, FR-18, D-22, D-23, D-35; AC-1, AC-6, AC-8, AC-10, AC-11,
AC-13, AC-14, AC-15, AC-18, AC-19, AC-29, AC-30, AC-31, AC-32, AC-33, AC-37, AC-38. Local tables
under `tmp_path`, mocked HTTP serving the sanitized fixtures, fake token, fake clocks, no real
sleep.
"""

import base64
import gzip
import hashlib
import io
import json
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import quote

import httpx
import pytest
import respx
from entsoe_ingest_support import (
    DAY,
    FAKE_TOKEN,
    FIXTURES,
    HOUR,
    NO_DATA,
    FakeEntsoe,
    FakeTime,
    Record,
    acknowledgement,
    fixture_body,
    load_document,
    requested_window,
    table_rows,
    table_version,
    windowed,
    windowed_between,
)
from entsoe_parser_support import (
    ZONE_BY_NAME,
    document,
    load_series,
    period,
    point,
    price_series,
    recorded,
)
from pydantic import SecretStr

from gridcarbon.config import Settings, load_settings
from gridcarbon.coverage import GapTooLargeError, MissingCoverageError
from gridcarbon.logging import configure_logging
from gridcarbon.ops import advance_watermarks, pipeline_runs_uri, watermarks_uri
from gridcarbon.sources.entsoe import ingest
from gridcarbon.sources.entsoe.client import EntsoeClient, EntsoeError
from gridcarbon.sources.entsoe.config import (
    ACTUAL_LOAD,
    DATASETS,
    DAY_AHEAD_PRICE,
    GENERATION_BY_TYPE,
    ZONES,
)
from gridcarbon.sources.entsoe.parser import parse_chunk
from gridcarbon.sources.entsoe.writers import bronze_uri, quarantine_uri, silver_uri
from gridcarbon.windows import TimeWindow

RUN_AT = datetime(2026, 12, 17, 10, 34, 56, tzinfo=UTC)
# The recorded day is 2026-12-15, so the effective window (72 h earlier) holds it in one chunk.
ONE_DAY = TimeWindow(datetime(2026, 12, 15, tzinfo=UTC), datetime(2026, 12, 16, tzinfo=UTC))
EFFECTIVE_END = ONE_DAY.end
# Ten effective days, so every pair has two chunks: 7 days and 3 days.
TEN_DAYS = TimeWindow(datetime(2026, 12, 10, tzinfo=UTC), datetime(2026, 12, 17, tzinfo=UTC))
DATASET_ORDER = [d.name for d in DATASETS]
ZONE_ORDER = [z.name for z in ZONES]
PAIR_ORDER = [(d, z) for d in DATASET_ORDER for z in ZONE_ORDER]
DATASET_BY_NAME = {dataset.name: dataset for dataset in DATASETS}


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
def entsoe(router: respx.MockRouter) -> FakeEntsoe:
    return FakeEntsoe(router)


@pytest.fixture
def logs() -> io.StringIO:
    buffer = io.StringIO()
    configure_logging(level="DEBUG", stream=buffer)
    return buffer


Run = Callable[..., FakeTime]


@pytest.fixture
def run(root: str, settings: Settings, entsoe: FakeEntsoe, logs: io.StringIO) -> Run:
    def start(
        requested: TimeWindow | None = ONE_DAY,
        *,
        run_id: str = "run-1",
        at: datetime = RUN_AT,
        **kwargs: Any,  # noqa: ANN401  # passed through to `run_ingest`
    ) -> FakeTime:
        time = FakeTime()
        ingest.run_ingest(
            root,
            settings,
            SecretStr(FAKE_TOKEN),
            run_id=run_id,
            requested=requested,
            now=Clock(at),
            clock=time.clock,
            sleep=time.sleep,
            **kwargs,
        )
        return time

    return start


def run_row(root: str, run_id: str = "run-1") -> Record:
    (row,) = [r for r in table_rows(pipeline_runs_uri(root)) if r["run_id"] == run_id]
    return row


def counts_of(row: Record) -> dict[str, dict[str, Any]]:
    counts: dict[str, dict[str, Any]] = json.loads(str(row["route_counts"]))
    return counts


def coverage(root: str) -> dict[tuple[str, str], object]:
    return {
        (str(r["route"]), str(r["respondent"])): r["covered_through"]
        for r in table_rows(watermarks_uri(root))
    }


def bronze(root: str, dataset: str) -> list[Record]:
    return table_rows(bronze_uri(root, DATASET_BY_NAME[dataset]))


def quarantine(root: str, dataset: str) -> list[Record]:
    return table_rows(quarantine_uri(root, DATASET_BY_NAME[dataset]))


def silver(root: str, dataset: str, zone: str | None = None) -> list[Record]:
    rows = table_rows(silver_uri(root, DATASET_BY_NAME[dataset]))
    return rows if zone is None else [r for r in rows if r["zone"] == zone]


def seed_coverage(root: str, settings: Settings, covered_through: datetime) -> None:
    for dataset in DATASETS:
        advance_watermarks(
            root,
            settings,
            source="entsoe",
            stream=dataset.stream,
            respondents=ZONE_ORDER,
            chunk=TimeWindow(covered_through, covered_through + HOUR),
            run_id="seed",
            updated_at=RUN_AT - DAY,
        )


def lines(logs: io.StringIO) -> list[dict[str, Any]]:
    return [json.loads(line) for line in logs.getvalue().splitlines()]


def fixture_rows(dataset: str, zone: str) -> int:
    """How many silver rows the recorded fixture of the pair gives."""
    case = f"{dataset}_{zone.lower().replace('-', '_')}"
    fixture = recorded(case)
    return len(parse_chunk(fixture.dataset, fixture.zone, fixture.body).silver)


# --- happy paths -----------------------------------------------------------------------------


def test_a_backfill_of_the_recorded_day_is_ingested(
    root: str, entsoe: FakeEntsoe, run: Run, logs: io.StringIO
) -> None:
    """AC-1, AC-18, AC-30: nine requests in run order, silver, watermarks at end - 1 h."""
    run()

    assert entsoe.pairs() == PAIR_ORDER
    # AC-30, D-16: the window is [start - 72 h, end) for every dataset, `A44` included.
    assert {
        (r.url.params["periodStart"], r.url.params["periodEnd"]) for _, _, r in entsoe.requests
    } == {("202612120000", "202612160000")}
    for dataset, zone in PAIR_ORDER:
        assert len(silver(root, dataset, zone)) == fixture_rows(dataset, zone), (dataset, zone)
        assert len(bronze(root, dataset)) == 3
    assert quarantine(root, ACTUAL_LOAD) == []
    assert coverage(root) == {(d, z): EFFECTIVE_END - HOUR for d, z in PAIR_ORDER}
    # AC-18: `source='entsoe'`, the dataset as route, the zone name (not the EIC) as respondent.
    assert {r["source"] for r in table_rows(watermarks_uri(root))} == {"entsoe"}
    assert {r["run_id"] for r in table_rows(watermarks_uri(root))} == {"run-1"}

    row = run_row(root)
    assert (row["status"], row["mode"], row["source"], row["command"]) == (
        "succeeded",
        "backfill",
        "entsoe",
        "ingest entsoe",
    )
    assert (row["requested_start"], row["requested_end"]) == (ONE_DAY.start, ONE_DAY.end)
    assert (row["effective_start"], row["effective_end"]) == (
        ONE_DAY.start - 3 * DAY,
        ONE_DAY.end,
    )
    assert row["error_summary"] is None
    counts = counts_of(row)
    assert set(counts) == set(DATASET_ORDER)
    assert counts[ACTUAL_LOAD] == {
        "chunks": 3,
        "pages": 3,
        "rows_fetched": 96 + 96 + 95,
        "inserted": 3 * 96,
        "updated": 0,
        "quarantined": 0,
    }
    started = [r for r in lines(logs) if r["event"] == "ingest run planned"]
    assert started[0]["run_id"] == "run-1"
    assert started[0]["window_start"] == "2026-12-12T00:00:00+00:00"


def test_one_run_uses_one_client_and_one_run_time(
    root: str, run: Run, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One `EntsoeClient` (so one throttle) and one `run_at` for silver, quarantine, watermarks."""
    created: list[EntsoeClient] = []

    class Counting(EntsoeClient):
        def __init__(self, *args: Any, **kwargs: Any) -> None:  # noqa: ANN401
            super().__init__(*args, **kwargs)
            created.append(self)

    monkeypatch.setattr(ingest, "EntsoeClient", Counting)

    time = run()

    assert len(created) == 1
    # Nine request starts, each one second after the previous one.
    assert time.sleeps == [1.0] * 8
    stamps = {
        r[column]
        for r in silver(root, ACTUAL_LOAD)
        for column in ("first_seen_at", "last_updated_at")
    }
    assert stamps == {RUN_AT}
    assert {r["updated_at"] for r in table_rows(watermarks_uri(root))} == {RUN_AT}
    assert run_row(root)["started_at"] == RUN_AT


def test_a_gzip_response_is_stored_decoded(root: str, run: Run) -> None:
    """D-34, FR-6, AC-7: the wire body is gzip; bronze holds the decoded text and its hash."""
    expected = fixture_body(ACTUAL_LOAD, "DE-LU")
    # The fake API compresses every body, with `Content-Encoding: gzip`.
    assert gzip.compress(expected) != expected

    run()

    (row,) = [r for r in bronze(root, ACTUAL_LOAD) if "10Y1001A1001A82H" in str(r["params"])]
    assert str(row["payload"]).encode("utf-8") == expected
    assert row["payload_hash"] == hashlib.sha256(expected).hexdigest()


def test_bronze_rows_hold_the_request_without_the_token(
    root: str, entsoe: FakeEntsoe, run: Run
) -> None:
    run()

    (row,) = [r for r in bronze(root, DAY_AHEAD_PRICE) if "10YFR-RTE------C" in str(r["params"])]
    assert json.loads(str(row["params"])) == sorted(
        [
            ["documentType", "A44"],
            ["in_Domain", "10YFR-RTE------C"],
            ["out_Domain", "10YFR-RTE------C"],
            ["contract_MarketAgreement.type", "A01"],
            ["periodStart", "202612120000"],
            ["periodEnd", "202612160000"],
        ]
    )
    assert (row["source"], row["route"], row["page_offset"], row["http_status"]) == (
        "entsoe",
        DAY_AHEAD_PRICE,
        0,
        200,
    )
    assert (row["requested_start"], row["requested_end"]) == (ONE_DAY.start, ONE_DAY.end)
    assert row["effective_start"] == ONE_DAY.start - 3 * DAY
    everything = json.dumps(
        [table_rows(bronze_uri(root, d)) for d in DATASETS], default=str
    ) + json.dumps(table_rows(pipeline_runs_uri(root)), default=str)
    for form in (
        FAKE_TOKEN,
        quote(FAKE_TOKEN, safe=""),
        base64.b64encode(FAKE_TOKEN.encode()).decode(),
    ):
        assert form not in everything


def test_de_lu_prices_keep_both_sequences_and_generation_keeps_both_directions(
    root: str, run: Run
) -> None:
    """D-33: two `A44` sequences per interval for DE-LU; `A75` generation and consumption."""
    run()

    de_lu = silver(root, DAY_AHEAD_PRICE, "DE-LU")
    assert {r["sequence"] for r in de_lu} == {"1", "2"}
    assert len(de_lu) == 384
    assert len({r["period_start_utc"] for r in de_lu}) == 192
    assert {r["sequence"] for r in silver(root, DAY_AHEAD_PRICE, "FR")} == {""}
    assert {r["units"] for r in de_lu} == {"EUR/MWH"}

    generation = silver(root, GENERATION_BY_TYPE, "ES")
    assert {r["direction"] for r in generation} == {"generation", "consumption"}
    # The same production type in both directions are two rows for one start.
    keys = {(r["psr_type"], r["direction"], r["period_start_utc"]) for r in generation}
    assert len(keys) == len(generation) == fixture_rows(GENERATION_BY_TYPE, "ES")
    assert {r["units"] for r in generation} == {"MAW"}


def test_a_regular_run_reaches_48_hours_past_end_but_covers_only_up_to_end(
    root: str, settings: Settings, entsoe: FakeEntsoe, run: Run
) -> None:
    """AC-29, FR-17: `A44` goes to end + 48 h, its future rows reach silver, coverage stops."""
    now = datetime(2026, 12, 16, 12, 34, 56, tzinfo=UTC)
    end = datetime(2026, 12, 16, 12, tzinfo=UTC)
    seed_coverage(root, settings, datetime(2026, 12, 15, 23, tzinfo=UTC))

    run(None, at=now)

    stops = {
        (dataset, r.url.params["periodStart"], r.url.params["periodEnd"])
        for dataset, _, r in entsoe.requests
    }
    assert stops == {
        (ACTUAL_LOAD, "202612131200", "202612161200"),
        (GENERATION_BY_TYPE, "202612131200", "202612161200"),
        (DAY_AHEAD_PRICE, "202612131200", "202612181200"),
    }
    starts = [r["period_start_utc"] for r in silver(root, DAY_AHEAD_PRICE, "FR")]
    assert any(isinstance(start, datetime) and start > end for start in starts)
    assert coverage(root) == {(d, z): end - HOUR for d, z in PAIR_ORDER}
    row = run_row(root)
    assert (row["mode"], row["requested_start"]) == ("regular", None)
    assert row["effective_end"] == end


def test_a_regular_run_with_a_gap_over_7_days_makes_no_request_and_writes_nothing(
    root: str, settings: Settings, router: respx.MockRouter, entsoe: FakeEntsoe, run: Run
) -> None:
    """AC-5: `end` is 2026-12-17T10:00; coverage to 12-10T07:00 leaves a gap of 7 days and 2 h."""
    covered = datetime(2026, 12, 10, 7, tzinfo=UTC)
    seed_coverage(root, settings, covered)
    before = coverage(root)

    with pytest.raises(GapTooLargeError):
        run(None)

    assert router.calls.call_count == 0
    assert entsoe.requests == []
    assert coverage(root) == before
    assert all(
        bronze(root, d.name) == [] and silver(root, d.name) == [] and quarantine(root, d.name) == []
        for d in DATASETS
    )
    row = run_row(root)
    assert (row["status"], row["error_summary"]) == ("failed", "run failed: GapTooLargeError")


def test_a_regular_run_without_a_watermark_fails_before_any_request(
    root: str, entsoe: FakeEntsoe, run: Run
) -> None:
    with pytest.raises(MissingCoverageError):
        run(None)

    assert entsoe.requests == []
    row = run_row(root)
    assert row["status"] == "failed"
    assert row["error_summary"] == "run failed: MissingCoverageError"


def test_day_ahead_rows_at_or_after_end_are_stored_but_are_not_data(
    root: str, settings: Settings, entsoe: FakeEntsoe, run: Run
) -> None:
    """D-17, AC-32: a chunk whose only rows lie after `end` does not move the watermark."""
    now = datetime(2026, 12, 16, 12, 34, 56, tzinfo=UTC)
    end = datetime(2026, 12, 16, 12, tzinfo=UTC)
    # Exactly 7 days of gap: `A44` then has a second chunk [end, end + 48 h).
    seeded = end - timedelta(days=7) - HOUR
    seed_coverage(root, settings, seeded)
    entsoe.serve = windowed

    def override(
        number: int, dataset: str, zone: str, request: httpx.Request
    ) -> httpx.Response | None:
        before_end = requested_window(request)[0] < end
        if dataset == DAY_AHEAD_PRICE and before_end:
            return httpx.Response(200, content=NO_DATA)
        return None

    entsoe.override = override

    # The rows after `end` are not data, so the end-of-run check fails the run (T7b).
    with pytest.raises(ingest.NoDataError):
        run(None, at=now)

    prices = silver(root, DAY_AHEAD_PRICE, "FR")
    assert len(prices) == 48
    assert all(r["period_start_utc"] >= end for r in prices)  # type: ignore[operator]
    assert coverage(root)[(DAY_AHEAD_PRICE, "FR")] == seeded
    assert coverage(root)[(ACTUAL_LOAD, "FR")] == end - HOUR


def test_a_chunk_that_spans_end_with_rows_only_after_it_does_not_advance_the_watermark(
    root: str, settings: Settings, entsoe: FakeEntsoe, run: Run
) -> None:
    """D-17, AC-32: the realistic case, tomorrow's prices published, today's not yet."""
    now = datetime(2026, 12, 16, 12, 34, 56, tzinfo=UTC)
    end = datetime(2026, 12, 16, 12, tzinfo=UTC)
    seeded = datetime(2026, 12, 15, 23, tzinfo=UTC)
    seed_coverage(root, settings, seeded)
    stamp = "%Y-%m-%dT%H:%MZ"
    future = document(
        price_series(
            [
                period(
                    end.strftime(stamp),
                    (end + 4 * HOUR).strftime(stamp),
                    "PT60M",
                    [point(i, str(50 + i), "price.amount") for i in range(1, 5)],
                )
            ],
            curve="A01",
            eic=ZONE_BY_NAME["FR"].eic,
        ),
        root="Publication_MarketDocument",
    )

    def override(
        number: int, dataset: str, zone: str, request: httpx.Request
    ) -> httpx.Response | None:
        if (dataset, zone) == (DAY_AHEAD_PRICE, "FR"):
            return httpx.Response(200, content=future)
        return None

    entsoe.override = override

    with pytest.raises(ingest.NoDataError, match=r"day_ahead_price/FR$"):
        run(None, at=now)

    assert len(silver(root, DAY_AHEAD_PRICE, "FR")) == 4
    assert coverage(root)[(DAY_AHEAD_PRICE, "FR")] == seeded
    assert coverage(root)[(DAY_AHEAD_PRICE, "ES")] == end - HOUR


# --- no data, D-35 ----------------------------------------------------------------------------


def test_a_no_data_chunk_writes_bronze_only_and_a_backfill_notes_the_empty_pair(
    root: str, entsoe: FakeEntsoe, run: Run, logs: io.StringIO
) -> None:
    """AC-10, D-35: bronze holds the acknowledgement; no rows, no watermark; the run succeeds."""

    def override(
        number: int, dataset: str, zone: str, request: httpx.Request
    ) -> httpx.Response | None:
        if (dataset, zone) == (ACTUAL_LOAD, "ES"):
            return httpx.Response(200, content=NO_DATA)
        return None

    entsoe.override = override

    run()

    assert silver(root, ACTUAL_LOAD, "ES") == []
    assert len(silver(root, ACTUAL_LOAD)) == 2 * 96
    assert len(bronze(root, ACTUAL_LOAD)) == 3
    assert (ACTUAL_LOAD, "ES") not in coverage(root)
    assert len(coverage(root)) == 8
    assert quarantine(root, ACTUAL_LOAD) == []

    row = run_row(root)
    assert row["status"] == "succeeded"
    counts = counts_of(row)
    assert counts[ACTUAL_LOAD]["empty_zones"] == ["ES"]
    assert counts[ACTUAL_LOAD]["chunks"] == 3
    assert "empty_zones" not in counts[GENERATION_BY_TYPE]
    warnings = [r for r in lines(logs) if r["level"] == "warning" and r.get("zone")]
    assert [(w["dataset"], w["zone"]) for w in warnings] == [(ACTUAL_LOAD, "ES")]
    assert FAKE_TOKEN not in logs.getvalue()


def test_a_backfill_with_no_data_anywhere_still_succeeds(
    root: str, entsoe: FakeEntsoe, run: Run
) -> None:
    entsoe.override = lambda *_: httpx.Response(200, content=NO_DATA)

    run()

    assert len(entsoe.requests) == 9
    assert table_rows(watermarks_uri(root)) == []
    assert all(table_rows(silver_uri(root, d)) == [] for d in DATASETS)
    counts = counts_of(run_row(root))
    assert {name: c["empty_zones"] for name, c in counts.items()} == {
        d: ZONE_ORDER for d in DATASET_ORDER
    }


def test_a_no_data_chunk_leaves_a_later_disjoint_chunk_from_moving_the_watermark(
    root: str, settings: Settings, entsoe: FakeEntsoe, run: Run
) -> None:
    """AC-31: chunk 1 has no data; chunk 2 is disjoint from the old watermark and leaves it."""
    old = datetime(2026, 12, 1, tzinfo=UTC)
    advance_watermarks(
        root,
        settings,
        source="entsoe",
        stream=DATASET_BY_NAME[ACTUAL_LOAD].stream,
        respondents=("DE-LU",),
        chunk=TimeWindow(old, old + HOUR),
        run_id="seed",
        updated_at=RUN_AT - DAY,
    )
    entsoe.serve = windowed

    def override(
        number: int, dataset: str, zone: str, request: httpx.Request
    ) -> httpx.Response | None:
        return httpx.Response(200, content=NO_DATA) if number == 1 else None

    entsoe.override = override

    run(TEN_DAYS)

    assert coverage(root)[(ACTUAL_LOAD, "DE-LU")] == old
    # Chunk 2 of the pair did reach silver.
    assert 0 < len(silver(root, ACTUAL_LOAD, "DE-LU")) == 3 * 24


# --- failures ---------------------------------------------------------------------------------

LOAD_DE_LU = (ACTUAL_LOAD, "DE-LU")
UNREAD = b"\xff\xfe not utf-8"
CUT_OFF = fixture_body(ACTUAL_LOAD, "DE-LU")[:2000]
# 3 invalid points of 40 are 7.5%, above the 5% limit (D-5); 2 of 40 is exactly 5%.
OVER_LIMIT = load_document(["1.5"] * 37 + ["bad"] * 3)
AT_LIMIT = load_document(["1.5"] * 38 + ["bad"] * 2)


class Boom(Exception):
    pass


def raising(*_: object, **__: object) -> Any:  # noqa: ANN401
    raise Boom


START = "2026-12-15T00:00Z"
END_HOUR = "2026-12-15T01:00Z"
# AC-34, AC-35, AC-39: structure violations fail the chunk after bronze.
A01_MISSING_POINT = document(
    load_series([period(START, END_HOUR, "PT15M", [point(i, "1") for i in (1, 2, 4)])], "A01")
)
A03_WITHOUT_POSITION_1 = document(
    load_series([period(START, END_HOUR, "PT15M", [point(2, "1")])], "A03")
)
PERIOD_WITHOUT_RESOLUTION = document(
    load_series([period(START, END_HOUR, None, [point(1, "1")])], "A03")
)

# name -> (what the first request gets, step to break, rows left in
#          (bronze, quarantine, silver, watermarks) of the first pair)
FAILURES = [
    pytest.param(
        httpx.Response(400, content=NO_DATA), None, (0, 0, 0, 0), "EntsoeError", id="http-400"
    ),
    pytest.param(httpx.Response(401), None, (0, 0, 0, 0), "EntsoeError", id="http-401"),
    pytest.param(
        httpx.Response(200, content=f"<a>{FAKE_TOKEN}</a>".encode()),
        None,
        (0, 0, 0, 0),
        "TokenEchoError",
        id="token-echo",
    ),
    pytest.param(
        httpx.Response(200, content=UNREAD), None, (0, 0, 0, 0), "DocumentError", id="not-utf8"
    ),
    pytest.param(None, "append_bronze", (0, 0, 0, 0), "Boom", id="bronze-write"),
    pytest.param(
        httpx.Response(200, content=acknowledgement("1234")),
        None,
        (1, 0, 0, 0),
        "DocumentError",
        id="other-acknowledgement",
    ),
    pytest.param(
        httpx.Response(200, content=CUT_OFF), None, (1, 0, 0, 0), "DocumentError", id="cut-off-xml"
    ),
    pytest.param(
        httpx.Response(200, content=A01_MISSING_POINT),
        None,
        (1, 0, 0, 0),
        "ParseError",
        id="a01-missing-point",
    ),
    pytest.param(
        httpx.Response(200, content=A03_WITHOUT_POSITION_1),
        None,
        (1, 0, 0, 0),
        "ParseError",
        id="a03-without-position-1",
    ),
    pytest.param(
        httpx.Response(200, content=PERIOD_WITHOUT_RESOLUTION),
        None,
        (1, 0, 0, 0),
        "ParseError",
        id="period-without-resolution",
    ),
    pytest.param(
        httpx.Response(200, content=b"<Other_MarketDocument/>"),
        None,
        (1, 0, 0, 0),
        "ParseError",
        id="wrong-root",
    ),
    pytest.param(
        httpx.Response(200, content=OVER_LIMIT),
        None,
        (1, 3, 0, 0),
        "QuarantineShareError",
        id="over-5-percent",
    ),
    pytest.param(
        httpx.Response(200, content=AT_LIMIT),
        "merge_quarantine",
        (1, 0, 0, 0),
        "Boom",
        id="quarantine-write",
    ),
    pytest.param(None, "merge_silver", (1, 0, 0, 0), "Boom", id="silver-write"),
    pytest.param(None, "advance_watermarks", (1, 0, 96, 0), "Boom", id="watermark-write"),
]


@pytest.mark.parametrize(("response", "broken", "left", "error"), FAILURES)
def test_a_failure_stops_the_run_and_leaves_only_the_earlier_steps(
    root: str,
    entsoe: FakeEntsoe,
    run: Run,
    logs: io.StringIO,
    monkeypatch: pytest.MonkeyPatch,
    response: httpx.Response | None,
    broken: str | None,
    left: tuple[int, int, int, int],
    error: str,
) -> None:
    """FR-5, D-22, D-23; AC-6, AC-11, AC-13, AC-14, AC-37, AC-38: nothing runs after a failure."""
    if response is not None:
        entsoe.override = lambda *_: response
    if broken is not None:
        monkeypatch.setattr(ingest, broken, raising)

    with pytest.raises(Exception) as caught:
        run()

    assert type(caught.value).__name__ == error
    assert len(entsoe.requests) == 1  # no later chunk or pair
    assert (
        len(bronze(root, ACTUAL_LOAD)),
        len(quarantine(root, ACTUAL_LOAD)),
        len(silver(root, ACTUAL_LOAD)),
        len(table_rows(watermarks_uri(root))),
    ) == left
    # Nothing was written for any later dataset either.
    assert all(silver(root, d) == [] and bronze(root, d) == [] for d in DATASET_ORDER[1:])

    row = run_row(root)
    assert row["status"] == "failed"
    summary = str(row["error_summary"])
    # A quarantine share adds its counts between the zone and the chunk (AC-14).
    assert summary.startswith(f"run failed: {error}; stream actual_load; zone DE-LU; ")
    assert "; chunk [" in summary
    assert counts_of(row)[ACTUAL_LOAD]["chunks"] == 0
    assert FAKE_TOKEN not in logs.getvalue() + summary


def test_the_pages_count_of_a_failed_run_keeps_what_was_written(
    root: str, entsoe: FakeEntsoe, run: Run
) -> None:
    entsoe.override = lambda *_: httpx.Response(200, content=OVER_LIMIT)

    with pytest.raises(Exception):  # noqa: B017
        run()

    counts = counts_of(run_row(root))[ACTUAL_LOAD]
    assert (counts["pages"], counts["rows_fetched"], counts["quarantined"], counts["inserted"]) == (
        1,
        40,
        3,
        0,
    )


def test_exactly_5_percent_quarantined_succeeds(root: str, entsoe: FakeEntsoe, run: Run) -> None:
    """AC-14, AC-12: the limit is on published points; the rest reaches silver."""

    def override(
        number: int, dataset: str, zone: str, request: httpx.Request
    ) -> httpx.Response | None:
        if (dataset, zone) == LOAD_DE_LU:
            return httpx.Response(200, content=AT_LIMIT)
        return None

    entsoe.override = override

    run()

    assert len(quarantine(root, ACTUAL_LOAD)) == 2
    assert len(silver(root, ACTUAL_LOAD, "DE-LU")) == 38
    assert counts_of(run_row(root))[ACTUAL_LOAD]["quarantined"] == 2
    assert coverage(root)[LOAD_DE_LU] == EFFECTIVE_END - HOUR


def test_a_failed_second_chunk_keeps_the_first_and_writes_nothing_of_the_second(
    root: str, entsoe: FakeEntsoe, run: Run
) -> None:
    """AC-6, AC-37: the failure is the run's error; no no-data check replaces it."""
    entsoe.serve = windowed
    entsoe.override = lambda number, *_: httpx.Response(400) if number == 2 else None

    with pytest.raises(EntsoeError) as caught:
        run(TEN_DAYS)

    assert caught.value.status_code == 400
    assert len(entsoe.requests) == 2
    # Effective window: 2026-12-07 to 2026-12-17. Chunk 1: seven days, 168 hourly rows.
    assert len(silver(root, ACTUAL_LOAD, "DE-LU")) == 7 * 24
    assert coverage(root) == {LOAD_DE_LU: datetime(2026, 12, 13, 23, tzinfo=UTC)}
    assert len(bronze(root, ACTUAL_LOAD)) == 1
    row = run_row(root)
    assert row["status"] == "failed"
    assert "chunk [2026-12-14T00:00:00+00:00, 2026-12-17T00:00:00+00:00)" in str(
        row["error_summary"]
    )
    assert "status 400" in str(row["error_summary"])
    assert counts_of(row)[ACTUAL_LOAD]["chunks"] == 1


def test_two_chunks_advance_the_watermark_contiguously(
    root: str, entsoe: FakeEntsoe, run: Run
) -> None:
    entsoe.serve = windowed

    run(TEN_DAYS)

    assert len(entsoe.requests) == 18
    assert coverage(root) == {(d, z): TEN_DAYS.end - HOUR for d, z in PAIR_ORDER}
    assert len(silver(root, ACTUAL_LOAD, "FR")) == 10 * 24


# --- write order ------------------------------------------------------------------------------


def test_each_chunk_writes_in_the_documented_order(
    root: str, entsoe: FakeEntsoe, run: Run, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Design "Flow": fetch, bronze, quarantine, silver, watermark; nothing else, once each."""
    events: list[str] = []
    for name in ("append_bronze", "merge_quarantine", "merge_silver", "advance_watermarks"):
        original = getattr(ingest, name)

        def spy(*args: Any, __name: str = name, __original: Any = original, **kwargs: Any) -> Any:  # noqa: ANN401
            events.append(__name)
            return __original(*args, **kwargs)

        monkeypatch.setattr(ingest, name, spy)

    def override(
        number: int, dataset: str, zone: str, request: httpx.Request
    ) -> httpx.Response | None:
        events.append("fetch")
        if (dataset, zone) == LOAD_DE_LU:
            return httpx.Response(200, content=AT_LIMIT)
        return None

    entsoe.override = override

    run()

    chunk = ["fetch", "append_bronze", "merge_silver", "advance_watermarks"]
    assert events[:5] == [
        "fetch",
        "append_bronze",
        "merge_quarantine",
        "merge_silver",
        "advance_watermarks",
    ]
    assert events[5:] == chunk * 8


def test_a_no_data_chunk_makes_no_write_after_bronze(
    entsoe: FakeEntsoe, run: Run, monkeypatch: pytest.MonkeyPatch
) -> None:
    events: list[str] = []
    for name in ("merge_quarantine", "merge_silver", "advance_watermarks", "parse_chunk"):
        monkeypatch.setattr(ingest, name, lambda *a, __n=name, **k: events.append(__n))
    entsoe.override = lambda *_: httpx.Response(200, content=NO_DATA)

    run()

    assert events == []


# --- the end-of-run no-data check, T7b -----------------------------------------------------------

REGULAR_AT = datetime(2026, 12, 16, 12, 34, 56, tzinfo=UTC)
REGULAR_END = datetime(2026, 12, 16, 12, tzinfo=UTC)
PRICE_DE_LU = (DAY_AHEAD_PRICE, "DE-LU")
LOAD_ES = (ACTUAL_LOAD, "ES")


def answering_no_data(*pairs: tuple[str, str]) -> Callable[..., httpx.Response | None]:
    def override(
        number: int, dataset: str, zone: str, request: httpx.Request
    ) -> httpx.Response | None:
        return httpx.Response(200, content=NO_DATA) if (dataset, zone) in pairs else None

    return override


def test_a_regular_run_with_empty_pairs_fails_at_the_end_naming_each(
    root: str, settings: Settings, entsoe: FakeEntsoe, run: Run, logs: io.StringIO
) -> None:
    """AC-32, D-17, D-23: every other chunk is committed, then one error names both pairs."""
    seed_coverage(root, settings, datetime(2026, 12, 15, 23, tzinfo=UTC))
    entsoe.override = answering_no_data(LOAD_ES, PRICE_DE_LU)

    with pytest.raises(ingest.NoDataError) as caught:
        run(None, at=REGULAR_AT)

    assert caught.value.pairs == (LOAD_ES, PRICE_DE_LU)  # run order
    assert len(entsoe.requests) == 9  # the check came after every chunk
    # Their watermarks are unchanged; every other pair's moved.
    seeded = datetime(2026, 12, 15, 23, tzinfo=UTC)
    expected = {(d, z): REGULAR_END - HOUR for d, z in PAIR_ORDER}
    expected |= {LOAD_ES: seeded, PRICE_DE_LU: seeded}
    assert coverage(root) == expected
    assert silver(root, ACTUAL_LOAD, "ES") == [] and silver(root, DAY_AHEAD_PRICE, "DE-LU") == []
    assert len(silver(root, ACTUAL_LOAD, "FR")) > 0 and len(silver(root, DAY_AHEAD_PRICE, "FR")) > 0

    row = run_row(root)
    assert row["status"] == "failed"
    summary = str(row["error_summary"])
    assert summary.startswith("run failed: NoDataError; no data for actual_load/ES, ")
    assert "day_ahead_price/DE-LU" in summary
    assert counts_of(row)[ACTUAL_LOAD]["chunks"] == 3
    assert "empty_zones" not in counts_of(row)[ACTUAL_LOAD]  # that is the backfill's record
    failed = [r for r in lines(logs) if r["event"] == "ingest run failed"]
    assert [r["error_type"] for r in failed] == ["NoDataError"]
    assert "actual_load/ES" in failed[0]["error"]
    assert FAKE_TOKEN not in logs.getvalue() + summary


def test_a_regular_run_whose_last_hours_are_missing_succeeds(
    root: str, settings: Settings, entsoe: FakeEntsoe, run: Run
) -> None:
    """AC-33, FR-18: data for part of the window is accepted; the watermark goes to end - 1 h."""
    seed_coverage(root, settings, datetime(2026, 12, 15, 23, tzinfo=UTC))

    def lagging(dataset: str, zone: str, request: httpx.Request) -> bytes:
        start, end = requested_window(request)
        return windowed_between(dataset, zone, start, end - 3 * HOUR)  # the last 3 h not yet out

    entsoe.serve = lagging

    run(None, at=REGULAR_AT)

    assert run_row(root)["status"] == "succeeded"
    assert coverage(root) == {(d, z): REGULAR_END - HOUR for d, z in PAIR_ORDER}


def test_a_technical_failure_is_not_replaced_by_the_no_data_check(
    root: str, settings: Settings, entsoe: FakeEntsoe, run: Run
) -> None:
    """AC-37: a pair already empty, then a failing chunk: the run's error is the failure."""
    seed_coverage(root, settings, datetime(2026, 12, 15, 23, tzinfo=UTC))

    def override(
        number: int, dataset: str, zone: str, request: httpx.Request
    ) -> httpx.Response | None:
        if (dataset, zone) == LOAD_ES:
            return httpx.Response(200, content=NO_DATA)
        if (dataset, zone) == (GENERATION_BY_TYPE, "FR"):
            return httpx.Response(200, content=UNREAD)
        return None

    entsoe.override = override

    with pytest.raises(Exception) as caught:
        run(None, at=REGULAR_AT)

    assert type(caught.value).__name__ == "DocumentError"
    assert entsoe.pairs()[-1] == (GENERATION_BY_TYPE, "FR")  # nothing ran after it
    row = run_row(root)
    assert str(row["error_summary"]).startswith("run failed: DocumentError; stream generation_by")
    assert "NoDataError" not in str(row["error_summary"])


# --- reruns -----------------------------------------------------------------------------------


def test_a_rerun_of_the_same_window_adds_no_commit_to_silver_quarantine_or_watermarks(
    root: str, entsoe: FakeEntsoe, run: Run
) -> None:
    """AC-15, NFR-7: bronze and `pipeline_runs` grow; nothing else does."""

    def override(
        number: int, dataset: str, zone: str, request: httpx.Request
    ) -> httpx.Response | None:
        if (dataset, zone) == LOAD_DE_LU:
            return httpx.Response(200, content=AT_LIMIT)
        return None

    entsoe.override = override
    run()
    uris = [silver_uri(root, d) for d in DATASETS]
    uris += [quarantine_uri(root, DATASET_BY_NAME[ACTUAL_LOAD]), watermarks_uri(root)]
    before = {uri: (table_version(uri), table_rows(uri)) for uri in uris}
    assert all(version is not None for version, _ in before.values())
    bronze_before = len(bronze(root, ACTUAL_LOAD))

    run(run_id="run-2", at=RUN_AT + timedelta(hours=1))

    assert {uri: (table_version(uri), table_rows(uri)) for uri in uris} == before
    assert len(bronze(root, ACTUAL_LOAD)) == 2 * bronze_before
    assert {r["run_id"] for r in table_rows(pipeline_runs_uri(root))} == {"run-1", "run-2"}
    rerun = counts_of(run_row(root, "run-2"))[ACTUAL_LOAD]
    assert (rerun["inserted"], rerun["updated"], rerun["quarantined"]) == (0, 0, 2)


def test_a_revised_value_updates_one_row_and_counts_a_revision(
    root: str, entsoe: FakeEntsoe, run: Run
) -> None:
    """AC-16: the key has one row with the new value; `first_seen_at` stays."""
    values = ["1.5"] * 40
    revised = ["1.5"] * 7 + ["9.75"] + ["1.5"] * 32

    def serving(content: bytes) -> Callable[..., httpx.Response | None]:
        def override(
            number: int, dataset: str, zone: str, request: httpx.Request
        ) -> httpx.Response | None:
            return httpx.Response(200, content=content) if (dataset, zone) == LOAD_DE_LU else None

        return override

    entsoe.override = serving(load_document(values))
    run()
    entsoe.override = serving(load_document(revised))
    later = RUN_AT + timedelta(hours=1)

    run(run_id="run-2", at=later)

    rows = silver(root, ACTUAL_LOAD, "DE-LU")
    (changed,) = [r for r in rows if r["value"] == 9.75]
    assert (changed["revision_count"], changed["first_seen_at"], changed["last_updated_at"]) == (
        1,
        RUN_AT,
        later,
    )
    assert changed["last_run_id"] == "run-2"
    assert {r["revision_count"] for r in rows if r is not changed} == {0}
    assert counts_of(run_row(root, "run-2"))[ACTUAL_LOAD]["updated"] == 1


def test_a_mixed_resolution_document_keeps_both_resolutions(
    root: str, entsoe: FakeEntsoe, run: Run
) -> None:
    """AC-8: rows keep their own resolution; nothing is aggregated."""
    mixed = (FIXTURES / "mtu_change_candidate_day_ahead_price_de_lu.xml").read_bytes()

    def override(
        number: int, dataset: str, zone: str, request: httpx.Request
    ) -> httpx.Response | None:
        if (dataset, zone) == (DAY_AHEAD_PRICE, "DE-LU"):
            return httpx.Response(200, content=mixed)
        return None

    entsoe.override = override

    run()

    rows = silver(root, DAY_AHEAD_PRICE, "DE-LU")
    assert {r["resolution"] for r in rows} == {"PT15M", "PT60M"}
    assert len(rows) == 504
