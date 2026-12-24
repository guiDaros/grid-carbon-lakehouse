"""Small silver lakes for the gold build, for tests and CI (spec 005, T2). No source API call.

Two kinds:

- `write_silver`: hand-written rows, through the silver writers of each source, so the tables
  have the real schemas. For the tests of one rule at a time.
- `ingest_fixtures`: the real ingestion code of the three sources, with HTTP mocked by respx
  from the recorded fixtures. The fixtures are of different dates, so the recorded weather is
  moved in memory: a request for hour `t` is answered with the values recorded for `t` plus
  `WEATHER_SHIFT`. The files are never modified.

Run as a script it ingests the fixtures into an empty directory and builds gold from them
(the `dbt build` step of CI):

    uv run python tests/tools/make_silver_lake.py <empty directory> <work directory>

The first run on a machine downloads the DuckDB `delta` extension (and `azure` for an `az://`
lake) into `~/.duckdb/extensions/`; later runs need no network (spike 005, F-7).
"""

import gzip
import hashlib
import json
import os
import sys
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Final

import httpx
import respx
from pydantic import SecretStr

from gridcarbon.config import Settings, load_settings
from gridcarbon.delta_io import append, create_if_missing
from gridcarbon.gold.build import run_dbt
from gridcarbon.sources.eia import writers as eia_writers
from gridcarbon.sources.eia.config import FUEL_TYPE_DATA, REGION_DATA
from gridcarbon.sources.eia.ingest import run_ingest as ingest_eia
from gridcarbon.sources.eia.parser import SilverRow as EiaRow
from gridcarbon.sources.entsoe import writers as entsoe_writers
from gridcarbon.sources.entsoe.config import (
    ACTUAL_LOAD,
    DATASETS,
    DAY_AHEAD_PRICE,
    GENERATION_BY_TYPE,
    ZONES,
)
from gridcarbon.sources.entsoe.ingest import run_ingest as ingest_entsoe
from gridcarbon.sources.entsoe.parser import SilverRow as EntsoeRow
from gridcarbon.sources.openmeteo import writers as openmeteo_writers
from gridcarbon.sources.openmeteo.config import (
    FORECAST_URL,
    HISTORICAL_FORECAST_URL,
    HOUR_FORMAT,
    VARIABLE_NAMES,
)
from gridcarbon.sources.openmeteo.config import ZONES as WEATHER_ZONES
from gridcarbon.sources.openmeteo.ingest import run_ingest as ingest_openmeteo
from gridcarbon.sources.openmeteo.parser import SilverRow as WeatherRow
from gridcarbon.windows import TimeWindow, parse_window

FIXTURES: Final = Path(__file__).resolve().parents[1] / "fixtures"
DBT_PROJECT: Final = Path(__file__).resolve().parents[2] / "dbt"
HOUR: Final = timedelta(hours=1)
QUARTER: Final = timedelta(minutes=15)
_STEP: Final = {"PT15M": QUARTER, "PT30M": 2 * QUARTER, "PT60M": HOUR}

# The windows asked of each source, and the fixed time the runs and the build happen at.
EIA_WINDOW: Final = parse_window("2025-01-15T18:00Z", "2025-01-15T21:00Z")
ENTSOE_WINDOW: Final = parse_window("2026-12-15T00:00Z", "2026-12-16T00:00Z")
WEATHER_WINDOW: Final = ENTSOE_WINDOW
WEATHER_SHIFT: Final = timedelta(days=3)
RUN_AT: Final = datetime(2026, 12, 23, tzinfo=UTC)

_RUN_ID: Final = "silver-lake"


# --- hand-written rows ----------------------------------------------------------------------


@dataclass(frozen=True)
class Load:
    """One interval of ENTSO-E actual load, MW."""

    zone: str
    start: datetime
    value: float
    resolution: str = "PT15M"


@dataclass(frozen=True)
class Generation:
    """One interval of ENTSO-E generation or consumption, MW."""

    zone: str
    psr_type: str
    start: datetime
    value: float
    direction: str = "generation"
    resolution: str = "PT15M"


@dataclass(frozen=True)
class Price:
    """One interval of an ENTSO-E day-ahead price."""

    zone: str
    start: datetime
    value: float
    sequence: str = ""
    resolution: str = "PT15M"


@dataclass(frozen=True)
class Region:
    """One hour of EIA `region-data`, MWh. `series_type` `DF` is the forecast."""

    respondent: str
    series_type: str
    start: datetime
    value: float | None


@dataclass(frozen=True)
class Fuel:
    """One hour of EIA `fuel-type-data`, MWh."""

    respondent: str
    fueltype: str
    start: datetime
    value: float | None


@dataclass(frozen=True)
class Weather:
    """One hour of weather; the five values in `VARIABLE_NAMES` order."""

    zone: str
    start: datetime
    values: tuple[float, float, float, float, float] = (10.0, 2.0, 5.0, 100.0, 50.0)


def quarters(hour: datetime, resolution: str = "PT15M") -> Iterator[datetime]:
    """The interval starts that make up `hour` at `resolution`."""
    step = _STEP[resolution]
    return (hour + index * step for index in range(HOUR // step))


def write_silver(
    root: str,
    settings: Settings,
    *,
    load: Sequence[Load] = (),
    generation: Sequence[Generation] = (),
    price: Sequence[Price] = (),
    region: Sequence[Region] = (),
    fuel: Sequence[Fuel] = (),
    weather: Sequence[Weather] = (),
) -> None:
    """Create the six required silver tables under `root` and append the rows.

    Appended, not merged, so that a test can also write duplicate keys.
    """
    entsoe_rows = {
        ACTUAL_LOAD: [_entsoe(r.zone, r.start, r.value, r.resolution, "MAW") for r in load],
        GENERATION_BY_TYPE: [
            _entsoe(
                r.zone,
                r.start,
                r.value,
                r.resolution,
                "MAW",
                psr_type=r.psr_type,
                direction=r.direction,
            )
            for r in generation
        ],
        DAY_AHEAD_PRICE: [
            _entsoe(r.zone, r.start, r.value, r.resolution, "EUR/MWH", sequence=r.sequence)
            for r in price
        ],
    }
    for dataset in DATASETS:
        entsoe_table = create_if_missing(
            entsoe_writers.silver_uri(root, dataset),
            entsoe_writers.silver_schema(dataset),
            settings,
        )
        if entsoe_rows[dataset.name]:
            data = entsoe_writers.silver_table(dataset, entsoe_rows[dataset.name], _RUN_ID, RUN_AT)
            append(entsoe_table, data)

    eia_rows = {
        REGION_DATA: [
            _eia(REGION_DATA, (r.respondent, r.series_type), r.start, r.value) for r in region
        ],
        FUEL_TYPE_DATA: [
            _eia(FUEL_TYPE_DATA, (r.respondent, r.fueltype), r.start, r.value) for r in fuel
        ],
    }
    for route, rows in eia_rows.items():
        eia_table = eia_writers.open_silver(root, route, settings)
        if rows:
            append(eia_table, eia_writers.silver_table(route, rows, _RUN_ID, RUN_AT))

    weather_table = openmeteo_writers.open_silver(root, settings)
    if weather:
        units = ("°C", "m/s", "m/s", "W/m²", "%")
        converted = [WeatherRow(r.zone, r.start, r.values, units, _digest(r)) for r in weather]
        append(weather_table, openmeteo_writers.silver_table(converted, _RUN_ID, RUN_AT))


def _digest(value: object) -> str:
    return hashlib.sha256(repr(value).encode()).hexdigest()


def _entsoe(
    zone: str,
    start: datetime,
    value: float,
    resolution: str,
    units: str,
    *,
    psr_type: str = "",
    direction: str = "",
    sequence: str = "",
) -> EntsoeRow:
    key = (zone, psr_type, direction, sequence, start, resolution, value)
    return EntsoeRow(
        zone, psr_type, direction, sequence, start, resolution, value, units, _digest(key)
    )


def _eia(route: str, facets: tuple[str, str], start: datetime, value: float | None) -> EiaRow:
    return EiaRow(route, facets, start, value, "megawatthours", _digest((facets, start, value)))


# --- the recorded fixtures ------------------------------------------------------------------


def recorded_weather(zone: str) -> dict[datetime, dict[str, float]]:
    """Source time -> the five values recorded for it, from both fixtures of the zone."""
    name = zone.lower().replace("-", "_")
    values: dict[datetime, dict[str, float]] = {}
    for kind in ("historical", "forecast"):
        hourly = json.loads((FIXTURES / "openmeteo" / f"{kind}_{name}.json").read_bytes())["hourly"]
        for index, text in enumerate(hourly["time"]):
            time = datetime.strptime(text, HOUR_FORMAT).replace(tzinfo=UTC)
            values[time] = {variable: hourly[variable][index] for variable in VARIABLE_NAMES}
    return values


def _eia_response(request: httpx.Request) -> httpx.Response:
    route = request.url.path.split("/")[-3]
    name = route.replace("-", "_")
    if route == REGION_DATA:
        forecast = "DF" in request.url.params.get_list("facets[type][]")
        name += "_forecast" if forecast else "_realised"
    return httpx.Response(200, content=(FIXTURES / "eia" / f"{name}_p1.json").read_bytes())


def _entsoe_response(request: httpx.Request) -> httpx.Response:
    documents = {"A65": ACTUAL_LOAD, "A75": GENERATION_BY_TYPE, "A44": DAY_AHEAD_PRICE}
    params = request.url.params
    dataset = documents[params["documentType"]]
    eic = params.get("outBiddingZone_Domain") or params["in_Domain"]
    zone = next(z.name for z in ZONES if z.eic == eic).lower().replace("-", "_")
    body = (FIXTURES / "entsoe" / f"{dataset}_{zone}.xml").read_bytes()
    return httpx.Response(
        200,
        content=gzip.compress(body),
        headers={"Content-Type": "text/xml", "Content-Encoding": "gzip"},
    )


def _weather_response(request: httpx.Request) -> httpx.Response:
    latitude = request.url.params["latitude"]
    zone = next(z.name for z in WEATHER_ZONES if z.latitude == latitude)
    first, last = (
        datetime.strptime(request.url.params[name], HOUR_FORMAT).replace(tzinfo=UTC)
        for name in ("start_hour", "end_hour")
    )
    name = zone.lower().replace("-", "_")
    body: dict[str, Any] = json.loads(  # the recorded envelope, with other hours
        (FIXTURES / "openmeteo" / f"forecast_{name}.json").read_bytes()
    )
    recorded = recorded_weather(zone)
    times = [first + index * HOUR for index in range((last - first) // HOUR + 1)]
    body["hourly"] = {
        "time": [time.strftime(HOUR_FORMAT) for time in times],
        **{
            variable: [recorded.get(time + WEATHER_SHIFT, {}).get(variable) for time in times]
            for variable in VARIABLE_NAMES
        },
    }
    return httpx.Response(200, json=body)


@contextmanager
def _mocked_sources() -> Iterator[None]:
    # Only httpx is intercepted: delta-rs and the Azure SDK do not use it.
    with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(host="api.eia.gov").mock(side_effect=_eia_response)
        router.get(host="web-api.tp.entsoe.eu").mock(side_effect=_entsoe_response)
        for url in (FORECAST_URL, HISTORICAL_FORECAST_URL):
            router.get(url__startswith=url).mock(side_effect=_weather_response)
        yield


def ingest_fixtures(root: str, settings: Settings) -> None:
    """Ingest the recorded fixtures of the three sources into the lake at `root`."""

    def ran_at(window: TimeWindow) -> Any:  # noqa: ANN401 - a `now` callable
        return lambda: window.end + HOUR

    with _mocked_sources():
        ingest_eia(
            root,
            settings,
            SecretStr("fake-eia-key"),
            run_id=_RUN_ID,
            requested=EIA_WINDOW,
            now=ran_at(EIA_WINDOW),
            clock=lambda: 0.0,
            sleep=lambda _: None,
        )
        ingest_entsoe(
            root,
            settings,
            SecretStr("fake-entsoe-token"),
            run_id=_RUN_ID,
            requested=ENTSOE_WINDOW,
            now=ran_at(ENTSOE_WINDOW),
            clock=lambda: 0.0,
            sleep=lambda _: None,
        )
        ingest_openmeteo(
            root,
            settings,
            run_id=_RUN_ID,
            requested=WEATHER_WINDOW,
            now=ran_at(WEATHER_WINDOW),
            clock=lambda: 0.0,
            sleep=lambda _: None,
        )


def main(arguments: Sequence[str]) -> int:
    lake, work = (Path(argument).resolve() for argument in arguments)
    work.mkdir(parents=True, exist_ok=True)
    root = lake.as_uri()
    # Run from the work directory, so that no `.env` of the developer is read.
    os.environ.setdefault("GRIDCARBON_DBT_PROJECT_DIR", str(DBT_PROJECT))
    os.chdir(work)
    settings = load_settings()
    ingest_fixtures(root, settings)
    result = run_dbt("build", root, settings, work / "gold.duckdb", now=RUN_AT)
    for node in result.nodes:
        print(f"{node.status:8} {node.unique_id} {node.message or ''}".rstrip())
    if result.error:
        print(result.error)
    print(f"dbt build: {len(result.nodes)} nodes, success={result.success}")
    return 0 if result.success else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
