"""A mocked Open-Meteo API, CLI driver and table readers for the run tests (specs/004, T6 to T8).

`FakeOpenMeteo` answers both hosts from the recorded fixtures of the zone. A request for exactly
the window a fixture was recorded with gets the fixture bytes unmodified. Any other window gets a
body cut from the recorded values of both fixtures of the zone (identical where they overlap,
D-24), with `null` for hours never recorded. Revisions, gaps and bad bodies are made in memory;
the files are never modified. It proves our code, not Open-Meteo behaviour. No network.
"""

import functools
import json
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
import respx
from deltalake import DeltaTable
from typer.testing import CliRunner, Result

from gridcarbon import cli
from gridcarbon.config import load_settings
from gridcarbon.delta_io import read_rows
from gridcarbon.ops import pipeline_runs_uri, watermarks_uri
from gridcarbon.sources.openmeteo.config import (
    FORECAST_URL,
    HISTORICAL_FORECAST_URL,
    HOUR_FORMAT,
    VARIABLE_NAMES,
    ZONES,
)
from gridcarbon.sources.openmeteo.ingest import run_ingest
from gridcarbon.sources.openmeteo.writers import bronze_uri, quarantine_uri, silver_uri
from gridcarbon.storage import delta_storage_options

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "openmeteo"
HOUR = timedelta(hours=1)
NAMES = [zone.name for zone in ZONES]
ZONE_BY_LATITUDE = {zone.latitude: zone.name for zone in ZONES}

# The forecast fixtures hold 2026-12-18T12:00 to 12-23T12:00: exactly a regular run at this hour.
END = datetime(2026, 12, 21, 12, tzinfo=UTC)
RUN_AT = END + timedelta(minutes=10)
BACKFILL_AT = END + timedelta(minutes=5)
BACKFILL = ["ingest", "openmeteo", "--start", "2026-12-21T00:00Z", "--end", "2026-12-21T12:00Z"]
BACKFILL_WINDOW = (datetime(2026, 12, 18, tzinfo=UTC), END)  # effective: padded by 72 h
REGULAR = ["ingest", "openmeteo"]

runner = CliRunner()

Record = dict[str, Any]
# (zone, host, request, body) -> the response to send instead, or None to send `body`.
Override = Callable[[str, str, httpx.Request, dict[str, Any]], httpx.Response | None]


def fixture_bytes(kind: str, zone: str) -> bytes:
    return (FIXTURES / f"{kind}_{zone.lower().replace('-', '_')}.json").read_bytes()


def requested_range(request: httpx.Request) -> tuple[datetime, datetime]:
    """`start_hour` and `end_hour` of a request, both inclusive."""
    first, last = (
        datetime.strptime(request.url.params[name], HOUR_FORMAT).replace(tzinfo=UTC)
        for name in ("start_hour", "end_hour")
    )
    return first, last


def recorded_values(zone: str) -> dict[str, dict[str, object]]:
    """Source time -> the five recorded values."""
    values: dict[str, dict[str, object]] = {}
    for kind in ("historical", "forecast"):
        hourly = json.loads(fixture_bytes(kind, zone))["hourly"]
        for index, time in enumerate(hourly["time"]):
            values[time] = {name: hourly[name][index] for name in VARIABLE_NAMES}
    return values


def body_for(zone: str, first: datetime, last: datetime) -> dict[str, Any]:
    """A response for `[first, last]` holding the recorded values (`null` where none)."""
    envelope: dict[str, Any] = json.loads(fixture_bytes("forecast", zone))
    values = recorded_values(zone)
    count = (last - first) // HOUR + 1
    times = [(first + i * HOUR).strftime(HOUR_FORMAT) for i in range(count)]
    envelope["hourly"] = {
        "time": times,
        **{name: [values.get(t, {}).get(name) for t in times] for name in VARIABLE_NAMES},
    }
    return envelope


class FakeOpenMeteo:
    """Answers both hosts on `router` and records every request."""

    def __init__(self, router: respx.MockRouter) -> None:
        self.requests: list[tuple[str, str, httpx.Request]] = []
        self.override: Override | None = None
        for url in (FORECAST_URL, HISTORICAL_FORECAST_URL):
            router.get(url__startswith=url).mock(side_effect=self._handle)

    def _handle(self, request: httpx.Request) -> httpx.Response:
        zone = ZONE_BY_LATITUDE[request.url.params["latitude"]]
        host = request.url.host
        self.requests.append((zone, host, request))
        first, last = requested_range(request)
        body = body_for(zone, first, last)
        if self.override is not None:
            response = self.override(zone, host, request, body)
            if response is not None:
                return response
        recorded = fixture_bytes("forecast", zone)
        times = json.loads(recorded)["hourly"]["time"]
        if [body["hourly"]["time"][0], body["hourly"]["time"][-1]] == [times[0], times[-1]]:
            return httpx.Response(200, content=recorded)
        return httpx.Response(200, json=body)

    def zones(self) -> list[str]:
        return [zone for zone, _, _ in self.requests]


def editing(change: Callable[[str, dict[str, Any]], None]) -> Override:
    """An override that applies `change(zone, body)` to every body."""

    def override(
        zone: str, host: str, request: httpx.Request, body: dict[str, Any]
    ) -> httpx.Response:
        change(zone, body)
        return httpx.Response(200, json=body)

    return override


def set_values(body: dict[str, Any], time: str, value: object, *names: str) -> None:
    index = body["hourly"]["time"].index(time)
    for name in names or VARIABLE_NAMES:
        body["hourly"][name][index] = value


def set_up_lake(monkeypatch: pytest.MonkeyPatch, value: str) -> str:
    monkeypatch.setenv("GRIDCARBON_STORAGE_URI", value)
    monkeypatch.delenv("GRIDCARBON_LOG_LEVEL", raising=False)
    return load_settings().require_storage_uri()


def invoke(monkeypatch: pytest.MonkeyPatch, arguments: list[str], *, at: datetime) -> Result:
    """The CLI as a user calls it, run at `at`, with no real waiting."""
    monkeypatch.setattr(
        cli,
        "run_openmeteo_ingest",
        functools.partial(run_ingest, now=lambda: at, clock=lambda: 0.0, sleep=lambda _: None),
    )
    return runner.invoke(cli.app, arguments)


def table(uri: str) -> DeltaTable | None:
    options = delta_storage_options(uri, load_settings()).get_secret_value()
    if not DeltaTable.is_deltatable(uri, storage_options=options):
        return None
    return DeltaTable(uri, storage_options=options)


def rows(uri: str) -> list[Record]:
    """Every row, in a stable order; empty if there is no table."""
    opened = table(uri)
    return [] if opened is None else sorted(read_rows(opened), key=repr)


def version(uri: str) -> int | None:
    opened = table(uri)
    return None if opened is None else opened.version()


def versions(root: str) -> list[int | None]:
    """Silver, quarantine and watermarks: what a rerun must not touch."""
    return [version(u) for u in (silver_uri(root), quarantine_uri(root), watermarks_uri(root))]


def silver(root: str) -> dict[tuple[str, datetime], Record]:
    return {(r["zone"], r["period_start_utc"]): r for r in rows(silver_uri(root))}


def bronze(root: str) -> list[Record]:
    return rows(bronze_uri(root))


def coverage(root: str, source: str = "openmeteo") -> dict[str, datetime]:
    return {
        r["respondent"]: r["covered_through"]
        for r in rows(watermarks_uri(root))
        if r["source"] == source
    }


def runs(root: str) -> list[Record]:
    return sorted(rows(pipeline_runs_uri(root)), key=lambda row: row["started_at"])


def counts(run: Record) -> dict[str, Any]:
    value: dict[str, Any] = json.loads(run["route_counts"])["weather_hourly"]
    return value


def logged(result: Result) -> list[dict[str, Any]]:
    """NFR-4: JSON on stderr only."""
    assert result.stdout == ""
    return [json.loads(line) for line in result.stderr.splitlines()]
