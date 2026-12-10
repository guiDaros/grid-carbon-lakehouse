"""`gridcarbon ingest eia` end to end, on a local lake and on Azurite (specs/002, T10b).

Only the CLI is driven. HTTP is mocked with respx and serves the recorded fixtures (the files
are never modified: an invalid record and revisions are added in memory), so this says nothing
about EIA, and Azurite says nothing about ADLS. The key is fake. The run time, the throttle
clock and the backoff sleep are injected, so nothing waits.

FR-1, FR-2, FR-10, FR-12, NFR-4, AC-5, AC-6, AC-10, AC-14, AC-22.
"""

import functools
import json
import logging
import secrets
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
import respx
import structlog
from deltalake import DeltaTable
from typer.testing import CliRunner, Result

from gridcarbon import cli
from gridcarbon.config import Settings, load_settings
from gridcarbon.delta_io import read_rows
from gridcarbon.ops import pipeline_runs_uri, watermarks_uri
from gridcarbon.sources.eia.ingest import run_ingest
from gridcarbon.sources.eia.writers import bronze_uri, quarantine_uri, silver_uri
from gridcarbon.storage import delta_storage_options

pytestmark = pytest.mark.integration

runner = CliRunner()

FAKE_KEY = "fake/eia+key=000000"
FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "eia"
HOUR = timedelta(hours=1)
REGION, FUEL, INTERCHANGE = "region-data", "fuel-type-data", "interchange-data"
ROUTES = (REGION, FUEL, INTERCHANGE)
RESPONDENTS = {"CISO", "ERCO"}

# The recorded window is [18:00, 21:00): labels 19, 20 and 21 (`docs/sources.md`).
START = datetime(2025, 1, 15, 18, tzinfo=UTC)
END = datetime(2025, 1, 15, 21, tzinfo=UTC)
BACKFILL = ["ingest", "eia", "--start", "2025-01-15T18:00Z", "--end", "2025-01-15T21:00Z"]
REGULAR = ["ingest", "eia"]

Record = dict[str, Any]


@dataclass
class RecordedEia:
    """Serves the recorded page of each stream, changed in memory as the flags say."""

    # Adds one record that fails validation to `fuel-type-data`: 1 of 52, under D-51's 5%.
    invalid_record: bool = True
    # Replaces the value of the first realised record of every route.
    revised_value: str | None = None
    unreachable: bool = False
    requests: list[httpx.Request] = field(default_factory=list)

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if self.unreachable:
            raise httpx.ConnectError(f"cannot reach {request.url}", request=request)
        route = request.url.path.split("/")[-3]
        forecast = "DF" in request.url.params.get_list("facets[type][]")
        name = route.replace("-", "_")
        if route == REGION:
            name += "_forecast" if forecast else "_realised"
        body = json.loads((FIXTURES / f"{name}_p1.json").read_bytes())
        data: list[Record] = body["response"]["data"]
        if self.revised_value is not None and not forecast:
            data[0]["value"] = self.revised_value
        if self.invalid_record and route == FUEL:
            data.append({**data[-1], "value": "not a number"})
            body["response"]["total"] = str(len(data))
        return httpx.Response(200, content=json.dumps(body).encode())

    def labels(self) -> dict[tuple[str, bool], tuple[str, str]]:
        """`start` and `end` labels asked for, by (route, forecast)."""
        return {
            (r.url.path.split("/")[-3], "DF" in r.url.params.get_list("facets[type][]")): (
                r.url.params["start"],
                r.url.params["end"],
            )
            for r in self.requests
        }


@pytest.fixture(autouse=True)
def restored_logging() -> Iterator[None]:
    """The CLI points the root logger at the runner's `stderr`, which is closed afterwards.

    Left in place, the next log record of any library (the Azure SDK's) would fail.
    """
    root = logging.getLogger()
    handlers, level = list(root.handlers), root.level
    yield
    logging.captureWarnings(False)
    root.handlers = handlers
    root.setLevel(level)
    structlog.reset_defaults()


@pytest.fixture
def eia() -> Iterator[RecordedEia]:
    fake = RecordedEia()
    # Only httpx is intercepted: delta-rs and the Azure SDK do not use it.
    with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(host="api.eia.gov").mock(side_effect=fake.handle)
        yield fake


@pytest.fixture(params=["local", "az"])
def lake(
    request: pytest.FixtureRequest,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> str:
    """An empty lake, configured through the environment only."""
    if request.param == "az":
        # Requested here only, so that the local variant creates no container.
        value = f"{request.getfixturevalue('azurite_root')}/{secrets.token_hex(8)}"
    else:
        value = str(tmp_path / "lake")
    monkeypatch.setenv("GRIDCARBON_STORAGE_URI", value)
    monkeypatch.setenv("EIA_API_KEY", FAKE_KEY)
    monkeypatch.delenv("GRIDCARBON_LOG_LEVEL", raising=False)
    return load_settings().require_storage_uri()


def invoke(monkeypatch: pytest.MonkeyPatch, arguments: list[str], *, at: datetime) -> Result:
    """The CLI as a user calls it, run at `at`, with no real waiting."""
    monkeypatch.setattr(
        cli,
        "run_ingest",
        functools.partial(run_ingest, now=lambda: at, clock=lambda: 0.0, sleep=lambda _: None),
    )
    return runner.invoke(cli.app, arguments)


def open_table(uri: str, settings: Settings) -> DeltaTable:
    return DeltaTable(uri, storage_options=delta_storage_options(uri, settings).get_secret_value())


def rows(uri: str) -> list[Record]:
    return read_rows(open_table(uri, load_settings()))


def versions(root: str) -> dict[str, int]:
    """Versions of the tables a rerun must not touch: silver, quarantine and watermarks."""
    uris = [silver_uri(root, route) for route in ROUTES]
    uris += [quarantine_uri(root, FUEL), watermarks_uri(root)]
    return {uri: open_table(uri, load_settings()).version() for uri in uris}


def silver(root: str) -> dict[tuple[object, ...], Record]:
    """Every silver row of the three tables, by natural key."""
    keys = {
        REGION: ("respondent", "type"),
        FUEL: ("respondent", "fueltype"),
        INTERCHANGE: ("fromba", "toba"),
    }
    return {
        (route, row[first], row[second], row["period_start_utc"]): row
        for route, (first, second) in keys.items()
        for row in rows(silver_uri(root, route))
    }


def covered(root: str) -> set[datetime]:
    watermarks = rows(watermarks_uri(root))
    assert len(watermarks) == 6  # three realised routes, two respondents; none for `DF`
    return {row["covered_through"] for row in watermarks}


def runs(root: str) -> list[Record]:
    return sorted(rows(pipeline_runs_uri(root)), key=lambda row: row["started_at"])


def bronze_pages(root: str) -> dict[str, int]:
    return {route: len(rows(bronze_uri(root, route))) for route in ROUTES}


def assert_json_log_lines(result: Result, window: tuple[datetime, datetime]) -> None:
    """NFR-4: JSON on stderr only, one run id, the source and the effective window."""
    assert result.stdout == ""
    lines = [json.loads(line) for line in result.stderr.splitlines()]
    assert lines
    assert len({line["run_id"] for line in lines}) == 1
    for line in lines:
        assert line["source"] == "eia"
        assert line["window_start"] == window[0].isoformat()
        assert line["window_end"] == window[1].isoformat()


def assert_no_key(root: str, results: list[Result]) -> None:
    """AC-10: not in bronze, in any other table, or in what was printed."""
    texts = [result.output for result in results]
    for route in ROUTES:
        texts.append(str(rows(bronze_uri(root, route))))
        texts.append(str(rows(silver_uri(root, route))))
    texts.append(str(rows(quarantine_uri(root, FUEL))))
    texts.append(str(runs(root)))
    for text in texts:
        assert FAKE_KEY not in text
        assert "api_key" not in text


def test_backfill_regular_run_rerun_and_revision(
    monkeypatch: pytest.MonkeyPatch, lake: str, eia: RecordedEia
) -> None:
    # --- 1. backfill of the recorded window ---
    first = invoke(monkeypatch, BACKFILL, at=END + timedelta(minutes=10))

    assert first.exit_code == 0, first.output
    assert_json_log_lines(first, (START - 72 * HOUR, END))
    assert set(eia.labels().values()) == {("2025-01-12T19", "2025-01-15T21")}
    after_backfill = silver(lake)
    for route, respondent_column in (
        (REGION, "respondent"),
        (FUEL, "respondent"),
        (INTERCHANGE, "fromba"),
    ):
        table = rows(silver_uri(lake, route))
        assert {row[respondent_column] for row in table} == RESPONDENTS
        assert {row["period_start_utc"] for row in table} == {START, START + HOUR, START + 2 * HOUR}
    assert (len(rows(silver_uri(lake, REGION))), len(rows(silver_uri(lake, FUEL)))) == (18, 51)
    assert len(rows(silver_uri(lake, INTERCHANGE))) == 39
    assert len(rows(quarantine_uri(lake, FUEL))) == 1
    assert covered(lake) == {END - HOUR}
    assert bronze_pages(lake) == {REGION: 2, FUEL: 1, INTERCHANGE: 1}

    # --- 2. regular run, one hour later ---
    eia.requests.clear()
    now = END + HOUR + timedelta(minutes=10)
    end = END + HOUR
    unchanged = versions(lake)

    second = invoke(monkeypatch, REGULAR, at=now)

    assert second.exit_code == 0, second.output
    assert_json_log_lines(second, (end - 72 * HOUR, end))
    # FR-10: the last 72 hours again; `DF` 72 hours past `end`.
    assert eia.labels()[(REGION, False)] == ("2025-01-12T23", "2025-01-15T22")
    assert eia.labels()[(REGION, True)] == ("2025-01-12T23", "2025-01-18T22")
    # The re-pulled rows are the same: only coverage moves.
    after_regular = versions(lake)
    watermarks = watermarks_uri(lake)
    assert {uri: v for uri, v in after_regular.items() if uri != watermarks} == {
        uri: v for uri, v in unchanged.items() if uri != watermarks
    }
    assert after_regular[watermarks] > unchanged[watermarks]
    assert covered(lake) == {end - HOUR}
    assert silver(lake) == after_backfill

    # --- 3. the same regular run again ---
    third = invoke(monkeypatch, REGULAR, at=now)

    assert third.exit_code == 0, third.output
    assert versions(lake) == after_regular  # no new commit on any of these tables
    assert silver(lake) == after_backfill
    assert bronze_pages(lake) == {REGION: 6, FUEL: 3, INTERCHANGE: 3}  # bronze appends

    # --- 4. EIA revises one value per route ---
    eia.revised_value = "4242"
    revised_at = now + timedelta(minutes=20)

    fourth = invoke(monkeypatch, REGULAR, at=revised_at)

    assert fourth.exit_code == 0, fourth.output
    after_revision = silver(lake)
    assert after_revision.keys() == after_backfill.keys()  # one row per key still
    changed = {key for key, row in after_revision.items() if row != after_backfill[key]}
    assert sorted(str(key[0]) for key in changed) == sorted(ROUTES)
    for key in changed:
        old, new = after_backfill[key], after_revision[key]
        assert (new["value"], new["revision_count"]) == (4242.0, 1)
        assert new["first_seen_at"] == old["first_seen_at"]
        assert new["last_updated_at"] == revised_at
        assert new["last_run_id"] != old["last_run_id"]

    # --- one row per run (FR-12) ---
    recorded = runs(lake)
    assert [(r["mode"], r["status"], r["error_summary"]) for r in recorded] == [
        ("backfill", "succeeded", None),
        ("regular", "succeeded", None),
        ("regular", "succeeded", None),
        ("regular", "succeeded", None),
    ]
    assert len({r["run_id"] for r in recorded}) == 4
    counts = [json.loads(r["route_counts"]) for r in recorded]
    assert [sum(stream["inserted"] for stream in run.values()) for run in counts] == [108, 0, 0, 0]
    assert [sum(stream["updated"] for stream in run.values()) for run in counts] == [0, 0, 0, 3]
    assert_no_key(lake, [first, second, third, fourth])


def test_failed_runs_are_recorded_and_write_no_data(
    monkeypatch: pytest.MonkeyPatch, lake: str, eia: RecordedEia
) -> None:
    succeeded = invoke(monkeypatch, BACKFILL, at=END + timedelta(minutes=10))
    assert succeeded.exit_code == 0, succeeded.output
    unchanged = versions(lake)
    pages = bronze_pages(lake)

    # AC-14: nine days later the gap is over 7 days: no request.
    eia.requests.clear()
    gap = invoke(monkeypatch, REGULAR, at=END + timedelta(days=9))

    assert gap.exit_code == 1
    assert eia.requests == []
    assert "GapTooLargeError" in gap.stderr

    # A transport error whose message quotes the URL with the key.
    eia.unreachable = True
    refused = invoke(monkeypatch, REGULAR, at=END + 2 * HOUR)

    assert refused.exit_code == 1
    assert len(eia.requests) == 5
    assert versions(lake) == unchanged
    assert bronze_pages(lake) == pages
    assert [(r["mode"], r["status"]) for r in runs(lake)] == [
        ("backfill", "succeeded"),
        ("regular", "failed"),
        ("regular", "failed"),
    ]
    summaries = sorted(r["error_summary"].split(";")[0] for r in runs(lake)[1:])
    assert summaries == ["run failed: EiaError", "run failed: GapTooLargeError"]
    assert_no_key(lake, [succeeded, gap, refused])
