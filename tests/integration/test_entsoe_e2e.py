"""`gridcarbon ingest entsoe` end to end, on a local lake and on Azurite (specs/003, T8).

Only the CLI is driven. HTTP is mocked with respx and serves the sanitized fixtures, gzip on the
wire (the files are never modified: a revision, an empty answer and a bad body are made in
memory), so this says nothing about ENTSO-E, and Azurite says nothing about ADLS. The token is
fake. The run time, the throttle clock and the backoff sleep are injected, so nothing waits.

FR-1, FR-2, FR-18, NFR-4, NFR-5; AC-1, AC-15, AC-23, AC-24, AC-26, AC-29, AC-30, AC-32, AC-37.
"""

import base64
import functools
import json
import logging
import secrets
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import quote

import httpx
import pytest
import respx
import structlog
from deltalake import DeltaTable
from entsoe_ingest_support import FAKE_TOKEN, NO_DATA, FakeEntsoe, fixture_body
from typer.testing import CliRunner, Result

from gridcarbon import cli
from gridcarbon.config import Settings, load_settings
from gridcarbon.delta_io import read_rows
from gridcarbon.ops import pipeline_runs_uri, watermarks_uri
from gridcarbon.sources.entsoe.config import ACTUAL_LOAD, DATASETS, DAY_AHEAD_PRICE, ZONES
from gridcarbon.sources.entsoe.ingest import run_ingest
from gridcarbon.sources.entsoe.writers import bronze_uri, quarantine_uri, silver_keys, silver_uri
from gridcarbon.storage import delta_storage_options

pytestmark = pytest.mark.integration

runner = CliRunner()

HOUR = timedelta(hours=1)
PAIRS = [(d.name, z.name) for d in DATASETS for z in ZONES]
BY_NAME = {d.name: d for d in DATASETS}
LOAD_ES = (ACTUAL_LOAD, "ES")
BACKFILL = ["ingest", "entsoe", "--start", "2026-12-15T00:00Z", "--end", "2026-12-16T00:00Z"]
REGULAR = ["ingest", "entsoe"]
REQUEST_TIME = "%Y%m%d%H%M"

BACKFILL_AT = datetime(2026, 12, 16, 0, 10, tzinfo=UTC)
# Hours of the regular runs; each run's `end` is the hour floor of its time.
FIRST_AT = datetime(2026, 12, 16, 1, 10, tzinfo=UTC)
REVISION_AT = datetime(2026, 12, 16, 1, 40, tzinfo=UTC)
EMPTY_AT = datetime(2026, 12, 16, 2, 10, tzinfo=UTC)
EMPTY_BACKFILL_AT = datetime(2026, 12, 16, 2, 20, tzinfo=UTC)
FAILING_AT = datetime(2026, 12, 16, 3, 10, tzinfo=UTC)

Record = dict[str, Any]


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
def entsoe() -> Iterator[FakeEntsoe]:
    # Only httpx is intercepted: delta-rs and the Azure SDK do not use it.
    with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        yield FakeEntsoe(router)


@pytest.fixture(params=["local", "az"])
def lake(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> str:
    """An empty lake, configured through the environment only."""
    if request.param == "az":
        # Requested here only, so that the local variant creates no container.
        value = f"{request.getfixturevalue('azurite_root')}/{secrets.token_hex(8)}"
    else:
        value = str(tmp_path / "lake")
    monkeypatch.setenv("GRIDCARBON_STORAGE_URI", value)
    monkeypatch.setenv("ENTSOE_API_TOKEN", FAKE_TOKEN)
    monkeypatch.delenv("GRIDCARBON_LOG_LEVEL", raising=False)
    return load_settings().require_storage_uri()


def invoke(monkeypatch: pytest.MonkeyPatch, arguments: list[str], *, at: datetime) -> Result:
    """The CLI as a user calls it, run at `at`, with no real waiting."""
    monkeypatch.setattr(
        cli,
        "run_entsoe_ingest",
        functools.partial(run_ingest, now=lambda: at, clock=lambda: 0.0, sleep=lambda _: None),
    )
    return runner.invoke(cli.app, arguments)


def open_table(uri: str, settings: Settings) -> DeltaTable:
    return DeltaTable(uri, storage_options=delta_storage_options(uri, settings).get_secret_value())


def rows(uri: str) -> list[Record]:
    return read_rows(open_table(uri, load_settings()))


def table_exists(uri: str) -> bool:
    options = delta_storage_options(uri, load_settings()).get_secret_value()
    return DeltaTable.is_deltatable(uri, storage_options=options)


def rows_or_empty(uri: str) -> list[Record]:
    """The rows of a table that may not exist: a run that failed early created none."""
    return rows(uri) if table_exists(uri) else []


def silver_rows(root: str, dataset: str) -> list[Record]:
    return rows(silver_uri(root, BY_NAME[dataset]))


def quarantined(root: str, dataset: str) -> list[Record]:
    """The quarantine table of a dataset, empty if it was never created."""
    return rows_or_empty(quarantine_uri(root, BY_NAME[dataset]))


def silver(root: str) -> dict[tuple[object, ...], Record]:
    """Every silver row of the three tables, by dataset and key."""
    return {
        (name, *(row[key] for key in silver_keys(BY_NAME[name]))): row
        for name in BY_NAME
        for row in silver_rows(root, name)
    }


def versions(root: str) -> dict[str, int]:
    """Versions of the tables a rerun must not touch: silver, quarantine and watermarks."""
    uris = [silver_uri(root, d) for d in DATASETS]
    uris += [quarantine_uri(root, d) for d in DATASETS if table_exists(quarantine_uri(root, d))]
    uris.append(watermarks_uri(root))
    return {uri: open_table(uri, load_settings()).version() for uri in uris}


def coverage(root: str) -> dict[tuple[str, str], datetime]:
    return {(r["route"], r["respondent"]): r["covered_through"] for r in rows(watermarks_uri(root))}


def runs(root: str) -> list[Record]:
    return sorted(rows(pipeline_runs_uri(root)), key=lambda row: row["started_at"])


def bronze_pages(root: str, dataset: str) -> int:
    return len(rows(bronze_uri(root, BY_NAME[dataset])))


def counts_of(row: Record) -> dict[str, dict[str, Any]]:
    counts: dict[str, dict[str, Any]] = json.loads(row["route_counts"])
    return counts


def logged(result: Result) -> list[dict[str, Any]]:
    """NFR-4: JSON on stderr only."""
    assert result.stdout == ""
    return [json.loads(line) for line in result.stderr.splitlines()]


def assert_json_log_lines(result: Result, window: tuple[datetime, datetime]) -> None:
    """NFR-4: one run id, the source and the effective window on every line."""
    lines = logged(result)
    assert lines
    assert len({line["run_id"] for line in lines}) == 1
    for line in lines:
        assert line["source"] == "entsoe"
        assert line["window_start"] == window[0].isoformat()
        assert line["window_end"] == window[1].isoformat()


def assert_no_token(root: str, results: list[Result]) -> None:
    """AC-23: not in bronze, in any other table, or in what was printed."""
    texts = [result.output + result.stderr for result in results]
    for dataset in DATASETS:
        for uri in (bronze_uri(root, dataset), silver_uri(root, dataset)):
            texts.append(str(rows_or_empty(uri)))
        texts.append(str(rows_or_empty(quarantine_uri(root, dataset))))
    texts += [str(rows_or_empty(pipeline_runs_uri(root))), str(rows_or_empty(watermarks_uri(root)))]
    encoded = [
        FAKE_TOKEN,
        quote(FAKE_TOKEN, safe=""),
        base64.b64encode(FAKE_TOKEN.encode()).decode(),
    ]
    for text in texts:
        for needle in (*encoded, "securityToken", "web-api.tp.entsoe.eu"):
            assert needle not in text


def answering(
    replace: dict[tuple[str, str], bytes],
) -> Any:  # noqa: ANN401  # an `Override` of `FakeEntsoe`, which lives in a test support module
    """An override serving `replace[(dataset, zone)]` (plain) and the fixtures otherwise."""

    def override(
        number: int, dataset: str, zone: str, request: httpx.Request
    ) -> httpx.Response | None:
        body = replace.get((dataset, zone))
        return None if body is None else httpx.Response(200, content=body)

    return override


def revised_load_de_lu() -> bytes:
    """The DE-LU load fixture with its first value changed: one revised position."""
    body = fixture_body(ACTUAL_LOAD, "DE-LU").decode()
    first = body.index("<quantity>")
    stop = body.index("</quantity>", first)
    return (body[: first + len("<quantity>")] + "9999.5" + body[stop:]).encode()


def test_backfill_regular_rerun_revision_and_no_data(
    monkeypatch: pytest.MonkeyPatch, lake: str, entsoe: FakeEntsoe
) -> None:
    # --- 1. backfill of the recorded day (AC-1, AC-30) ---
    first = invoke(monkeypatch, BACKFILL, at=BACKFILL_AT)

    assert first.exit_code == 0, first.stderr
    end = datetime(2026, 12, 16, tzinfo=UTC)
    assert_json_log_lines(first, (end - timedelta(days=4), end))
    assert entsoe.pairs() == PAIRS
    # AC-30: no request, `A44` included, goes past the window.
    assert {r.url.params["periodEnd"] for _, _, r in entsoe.requests} == {"202612160000"}
    for dataset in BY_NAME:
        assert {r["zone"] for r in silver_rows(lake, dataset)} == {z.name for z in ZONES}
        assert bronze_pages(lake, dataset) == 3
    after_backfill = silver(lake)
    assert after_backfill
    assert coverage(lake) == {pair: end - HOUR for pair in PAIRS}
    assert not any(
        table_exists(quarantine_uri(lake, d)) and rows(quarantine_uri(lake, d)) for d in DATASETS
    )

    # --- 2. regular run, an hour later (AC-29) ---
    entsoe.requests.clear()
    unchanged = versions(lake)
    regular_end = datetime(2026, 12, 16, 1, tzinfo=UTC)

    second = invoke(monkeypatch, REGULAR, at=FIRST_AT)

    assert second.exit_code == 0, second.stderr
    assert_json_log_lines(second, (regular_end - timedelta(days=3), regular_end))
    stops = {(d, r.url.params["periodEnd"]) for d, _, r in entsoe.requests}
    assert stops == {
        ("actual_load", "202612160100"),
        ("generation_by_type", "202612160100"),
        ("day_ahead_price", "202612180100"),  # `end` + 48 h
    }
    # The re-pulled rows are the same: only coverage moves, to `end` - 1 h (not past it).
    after_regular = versions(lake)
    watermarks = watermarks_uri(lake)
    assert {u: v for u, v in after_regular.items() if u != watermarks} == {
        u: v for u, v in unchanged.items() if u != watermarks
    }
    assert after_regular[watermarks] > unchanged[watermarks]
    assert coverage(lake) == {pair: regular_end - HOUR for pair in PAIRS}
    assert silver(lake) == after_backfill
    future = [r for r in silver_rows(lake, DAY_AHEAD_PRICE) if r["period_start_utc"] >= regular_end]
    assert future  # day-ahead rows past `end` reach silver (AC-29)

    # --- 3. the same regular run again (AC-15) ---
    third = invoke(monkeypatch, REGULAR, at=FIRST_AT)

    assert third.exit_code == 0, third.stderr
    assert versions(lake) == after_regular  # no new commit on silver, quarantine or watermarks
    assert silver(lake) == after_backfill
    assert bronze_pages(lake, ACTUAL_LOAD) == 9  # bronze appends

    # --- 4. ENTSO-E revises one DE-LU load value ---
    revised = {(ACTUAL_LOAD, "DE-LU"): revised_load_de_lu()}  # upstream keeps it from now on
    entsoe.override = answering(revised)

    fourth = invoke(monkeypatch, REGULAR, at=REVISION_AT)

    assert fourth.exit_code == 0, fourth.stderr
    after_revision = silver(lake)
    assert after_revision.keys() == after_backfill.keys()  # one row per key still
    (key,) = [k for k, row in after_revision.items() if row != after_backfill[k]]
    old, new = after_backfill[key], after_revision[key]
    assert (new["value"], new["revision_count"]) == (9999.5, 1)
    assert new["first_seen_at"] == old["first_seen_at"]
    assert new["last_updated_at"] == REVISION_AT
    assert new["last_run_id"] != old["last_run_id"]

    # --- 5. a regular run in which one pair answers only "no data" (AC-32) ---
    entsoe.override = answering({**revised, LOAD_ES: NO_DATA})
    before_empty = coverage(lake)
    empty_end = datetime(2026, 12, 16, 2, tzinfo=UTC)

    fifth = invoke(monkeypatch, REGULAR, at=EMPTY_AT)

    assert fifth.exit_code == 1
    last = logged(fifth)[-1]
    assert (last["event"], last["error_type"]) == ("ingest entsoe failed", "NoDataError")
    assert last["error"].endswith("actual_load/ES")
    # Every other pair ran to the end and committed; ES keeps its watermark.
    now_covered = coverage(lake)
    assert now_covered[LOAD_ES] == before_empty[LOAD_ES]
    assert {p: c for p, c in now_covered.items() if p != LOAD_ES} == {
        p: empty_end - HOUR for p in PAIRS if p != LOAD_ES
    }
    assert silver(lake) == after_revision
    assert bronze_pages(lake, ACTUAL_LOAD) == 9 + 3 + 3
    failed = runs(lake)[-1]
    assert failed["status"] == "failed"
    assert str(failed["error_summary"]).startswith("run failed: NoDataError; no data for ")
    assert "actual_load/ES" in str(failed["error_summary"])
    assert counts_of(failed)[ACTUAL_LOAD]["chunks"] == 3

    # --- 6. a backfill with the same answer succeeds, warns and records it (D-35) ---
    sixth = invoke(monkeypatch, BACKFILL, at=EMPTY_BACKFILL_AT)

    assert sixth.exit_code == 0, sixth.stderr
    warnings = [line for line in logged(sixth) if line["level"] == "warning"]
    assert [(w["dataset"], w["zone"]) for w in warnings] == [LOAD_ES]
    recorded = runs(lake)[-1]
    assert recorded["status"] == "succeeded"
    assert counts_of(recorded)[ACTUAL_LOAD]["empty_zones"] == ["ES"]
    assert "empty_zones" not in counts_of(recorded)["generation_by_type"]
    assert coverage(lake)[LOAD_ES] == before_empty[LOAD_ES]

    # --- 7. a technical failure and an empty pair: the technical error wins (AC-37) ---
    entsoe.requests.clear()
    entsoe.override = answering(
        {**revised, LOAD_ES: NO_DATA, ("generation_by_type", "FR"): b"\xff\xfe"}
    )

    seventh = invoke(monkeypatch, REGULAR, at=FAILING_AT)

    assert seventh.exit_code == 1
    assert [line["error_type"] for line in logged(seventh) if "error_type" in line] == [
        "DocumentError",
        "DocumentError",
    ]
    assert entsoe.pairs()[-1] == ("generation_by_type", "FR")  # nothing ran after it
    stopped = runs(lake)[-1]
    assert str(stopped["error_summary"]).startswith("run failed: DocumentError; stream generation")
    assert "NoDataError" not in str(stopped["error_summary"])

    # --- one row per run (AC-15, AC-20), and the token nowhere (AC-23) ---
    recorded_runs = runs(lake)
    assert [(r["mode"], r["status"]) for r in recorded_runs] == [
        ("backfill", "succeeded"),
        ("regular", "succeeded"),
        ("regular", "succeeded"),
        ("regular", "succeeded"),
        ("regular", "failed"),
        ("backfill", "succeeded"),
        ("regular", "failed"),
    ]
    assert len({r["run_id"] for r in recorded_runs}) == 7
    inserted = [sum(c["inserted"] for c in counts_of(r).values()) for r in recorded_runs[:4]]
    assert inserted[0] > 0 and inserted[1:] == [0, 0, 0]
    assert_no_token(lake, [first, second, third, fourth, fifth, sixth, seventh])


@pytest.mark.parametrize(
    "encode",
    [
        lambda token: token,
        lambda token: quote(token, safe=""),
        lambda token: base64.b64encode(token.encode()).decode(),
    ],
    ids=["raw", "url-encoded", "base64"],
)
def test_a_response_echoing_the_token_aborts_the_chunk_and_writes_nothing(
    monkeypatch: pytest.MonkeyPatch,
    lake: str,
    entsoe: FakeEntsoe,
    encode: Any,  # noqa: ANN401
) -> None:
    """AC-24: the run aborts; no bronze, silver or watermark; the token is nowhere."""
    echoed = f"<x>{encode(FAKE_TOKEN)}</x>".encode()
    entsoe.override = lambda *_: httpx.Response(200, content=echoed)

    result = invoke(monkeypatch, BACKFILL, at=BACKFILL_AT)

    assert result.exit_code == 1
    assert len(entsoe.requests) == 1
    assert logged(result)[-1]["error_type"] == "TokenEchoError"
    assert not any(table_exists(bronze_uri(lake, d)) for d in DATASETS)
    assert not any(table_exists(silver_uri(lake, d)) for d in DATASETS)
    assert not table_exists(watermarks_uri(lake))
    (run,) = runs(lake)
    assert run["status"] == "failed"
    assert_no_token(lake, [result])
