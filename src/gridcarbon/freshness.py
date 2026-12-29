"""`ops check-freshness`: how old is the newest hour of every silver series (specs/006, D-11).

A series is (source, dataset, zone), the zone being the respondent for EIA (the `fromba` for
interchange). The expected series come from the source configs, so one that is absent is
reported, not forgotten. Its lag is the check time minus the start of its newest hour; it is
stale when the lag is over its SLA. Day-ahead prices are published ahead, so theirs is a lead
rule (D-17): stale when the newest period starts less than the SLA after the check time.
Forecasts do not count. Reads with delta-rs, writes nothing.

Limitation: one fuel type, neighbour or production type that stops is hidden by the others of
its zone.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from types import MappingProxyType
from typing import Final

from deltalake import DeltaTable, QueryBuilder

from gridcarbon.config import Settings
from gridcarbon.ops import read_coverage
from gridcarbon.sources.eia import config as eia_config
from gridcarbon.sources.eia import writers as eia_writers
from gridcarbon.sources.entsoe import config as entsoe_config
from gridcarbon.sources.entsoe import writers as entsoe_writers
from gridcarbon.sources.openmeteo import config as openmeteo_config
from gridcarbon.sources.openmeteo import writers as openmeteo_writers
from gridcarbon.storage import delta_storage_options

_EPOCH: Final = datetime(1970, 1, 1, tzinfo=UTC)
_MICROSECOND: Final = timedelta(microseconds=1)
_HOUR: Final = timedelta(hours=1)

# D-12, D-16, D-17: proposed, to revisit after weeks of real runs. (source, dataset) -> the
# largest accepted lag, or for `LEAD_SERIES` the smallest accepted lead. The observed lags and
# the reasoning are in specs/006, design.md, "Freshness SLAs".
SLAS: Final[Mapping[tuple[str, str], timedelta]] = MappingProxyType(
    {
        ("eia", "region_hourly"): timedelta(hours=6),
        ("eia", "fuel_type_hourly"): timedelta(hours=48),
        # Under the 72 h re-pull, so that it warns while the data can still be re-pulled.
        ("eia", "interchange_hourly"): timedelta(hours=60),
        ("entsoe", "actual_load"): timedelta(hours=6),
        ("entsoe", "generation_by_type"): timedelta(hours=6),
        ("entsoe", "day_ahead_price"): timedelta(hours=6),
        ("openmeteo", "weather_hourly"): timedelta(hours=3),
    }
)
LEAD_SERIES: Final = frozenset({("entsoe", "day_ahead_price")})


class Status(StrEnum):
    FRESH = "fresh"
    STALE = "stale"
    NO_DATA = "no_data"


@dataclass(frozen=True)
class SeriesFreshness:
    source: str
    dataset: str
    zone: str
    latest: datetime | None
    lag: timedelta | None
    sla: timedelta
    status: Status
    lead: bool = False


@dataclass(frozen=True)
class _Dataset:
    source: str
    dataset: str
    uri: str
    zone_column: str
    zones: tuple[str, ...]
    where: str = "true"


def evaluate(
    latest: datetime | None, now: datetime, sla: timedelta, *, lead: bool = False
) -> Status:
    """A lag of exactly the SLA is fresh, and with `lead` a lead of exactly the SLA."""
    if latest is None:
        return Status.NO_DATA
    fresh = latest - now >= sla if lead else now - latest <= sla
    return Status.FRESH if fresh else Status.STALE


def check_freshness(root: str, settings: Settings, *, now: datetime) -> list[SeriesFreshness]:
    """Every expected series, in source, dataset and zone order."""
    weather_coverage = read_coverage(root, settings, "openmeteo")
    results: list[SeriesFreshness] = []
    for dataset in _datasets(root, now):
        latest = _latest_hours(dataset, settings)
        sla = SLAS[(dataset.source, dataset.dataset)]
        lead = (dataset.source, dataset.dataset) in LEAD_SERIES
        for zone in dataset.zones:
            newest = latest.get(zone)
            if dataset.source == "openmeteo":
                # Silver holds forecasts, which would look current for two days after the
                # ingestion stopped: no hour counts beyond what was fetched as past (D-13).
                covered = weather_coverage.get((openmeteo_config.WEATHER_HOURLY, zone))
                newest = None if newest is None or covered is None else min(newest, covered)
            results.append(
                SeriesFreshness(
                    dataset.source,
                    dataset.dataset,
                    zone,
                    newest,
                    None if newest is None else now - newest,
                    sla,
                    evaluate(newest, now, sla, lead=lead),
                    lead,
                )
            )
    return results


def report(results: list[SeriesFreshness], now: datetime) -> dict[str, object]:
    """The structured result, JSON-serialisable."""
    return {
        "checked_at": now.isoformat(),
        "not_fresh": sum(result.status is not Status.FRESH for result in results),
        "series": [
            {
                "source": result.source,
                "dataset": result.dataset,
                "zone": result.zone,
                "latest_period_start_utc": (
                    None if result.latest is None else result.latest.isoformat()
                ),
                "lag_seconds": None if result.lag is None else int(result.lag.total_seconds()),
                "sla_seconds": int(result.sla.total_seconds()),
                "rule": "min_lead" if result.lead else "max_lag",
                "status": result.status.value,
            }
            for result in results
        ],
    }


def _datasets(root: str, now: datetime) -> list[_Dataset]:
    respondents = eia_config.RESPONDENTS
    # `region-data` holds the demand forecast; a null value is a period without data.
    wheres = {
        eia_config.REGION_DATA: "NOT is_forecast AND value IS NOT NULL",
        eia_config.FUEL_TYPE_DATA: "value IS NOT NULL",
        eia_config.INTERCHANGE_DATA: "value IS NOT NULL",
    }
    datasets = [
        _Dataset(
            "eia",
            eia_writers.SILVER_DATASETS[route],
            eia_writers.silver_uri(root, route),
            eia_config.ROUTE_FACETS[route][0],
            respondents,
            wheres[route],
        )
        for route in eia_config.ROUTES
    ]
    zones = tuple(zone.name for zone in entsoe_config.ZONES)
    datasets += [
        _Dataset("entsoe", item.name, entsoe_writers.silver_uri(root, item), "zone", zones, "true")
        for item in entsoe_config.DATASETS
    ]
    # Ended hours only: `period_start_utc` at most one hour ago.
    last_start = (now - _HOUR - _EPOCH) // _MICROSECOND
    datasets.append(
        _Dataset(
            "openmeteo",
            openmeteo_config.WEATHER_HOURLY,
            openmeteo_writers.silver_uri(root),
            "zone",
            tuple(zone.name for zone in openmeteo_config.ZONES),
            f"period_start_utc <= arrow_cast({last_start}, "
            "'Timestamp(Microsecond, Some(\"UTC\"))')",
        )
    )
    return datasets


def _latest_hours(dataset: _Dataset, settings: Settings) -> dict[str, datetime]:
    """Newest `period_start_utc` by zone; empty if there is no table yet."""
    options = delta_storage_options(dataset.uri, settings).get_secret_value()
    if not DeltaTable.is_deltatable(dataset.uri, storage_options=options):
        return {}
    table = DeltaTable(dataset.uri, storage_options=options)
    # Every part of the text is a constant of ours or an integer. The timestamp is read as an
    # integer: arro3's own conversion needs `tzdata` on Windows.
    query = (
        f'SELECT "{dataset.zone_column}" AS zone, '  # noqa: S608
        "arrow_cast(max(period_start_utc), 'Int64') AS latest "
        f'FROM t WHERE {dataset.where} GROUP BY "{dataset.zone_column}"'
    )
    result = QueryBuilder().register("t", table).execute(query).read_all()
    return {
        str(zone): _EPOCH + micros * _MICROSECOND
        for zone, micros in zip(
            result.column("zone").to_pylist(), result.column("latest").to_pylist(), strict=True
        )
        if isinstance(micros, int)
    }
