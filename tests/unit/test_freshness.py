"""`ops check-freshness` on silver written by the real writers (specs/006, AC-11 to AC-13)."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from deltalake import DeltaTable
from make_silver_lake import Fuel, Generation, Load, Price, Region, Weather, write_silver

from gridcarbon.config import Settings, load_settings
from gridcarbon.coverage import Stream
from gridcarbon.freshness import (
    LEAD_SERIES,
    SLAS,
    SeriesFreshness,
    Status,
    check_freshness,
    evaluate,
    report,
)
from gridcarbon.ops import advance_watermarks, watermarks_uri
from gridcarbon.sources.openmeteo.writers import silver_uri
from gridcarbon.windows import TimeWindow

NOW = datetime(2026, 12, 28, 12, tzinfo=UTC)
HOUR = timedelta(hours=1)
JUST = timedelta(microseconds=1)


@pytest.fixture
def settings() -> Settings:
    return load_settings()


@pytest.fixture
def root(tmp_path: Path) -> str:
    return (tmp_path / "lake").as_uri()


def cover(root: str, settings: Settings, zone: str, through: datetime) -> None:
    advance_watermarks(
        root,
        settings,
        source="openmeteo",
        stream=Stream("weather_hourly", forecast=False),
        respondents=[zone],
        chunk=TimeWindow(through, through + HOUR),
        run_id="test",
        updated_at=NOW,
    )


def series(
    root: str, settings: Settings, now: datetime = NOW
) -> dict[tuple[str, str], SeriesFreshness]:
    return {(r.dataset, r.zone): r for r in check_freshness(root, settings, now=now)}


@pytest.mark.parametrize("sla", sorted(set(SLAS.values())))
def test_exactly_at_the_sla_is_fresh_and_just_over_is_stale(sla: timedelta) -> None:
    assert evaluate(NOW - sla, NOW, sla) is Status.FRESH
    assert evaluate(NOW - sla - JUST, NOW, sla) is Status.STALE
    assert evaluate(None, NOW, sla) is Status.NO_DATA


def test_an_empty_lake_reports_every_series_without_data_and_writes_nothing(
    root: str, settings: Settings, tmp_path: Path
) -> None:
    results = check_freshness(root, settings, now=NOW)

    assert len(results) == 2 * 3 + 3 * 3 + 5
    assert {r.status for r in results} == {Status.NO_DATA}
    assert not (tmp_path / "lake").exists()


def test_each_dataset_at_its_sla_boundary(root: str, settings: Settings) -> None:
    def at(source: str, dataset: str) -> datetime:
        sla = SLAS[(source, dataset)]
        return NOW + sla if (source, dataset) in LEAD_SERIES else NOW - sla

    interchange_lag = SLAS[("eia", "interchange_hourly")]
    write_silver(
        root,
        settings,
        load=[Load("FR", at("entsoe", "actual_load"), 1.0)],
        generation=[Generation("FR", "B16", at("entsoe", "generation_by_type"), 1.0)],
        price=[Price("FR", at("entsoe", "day_ahead_price"), 1.0)],
        region=[Region("CISO", "D", at("eia", "region_hourly"), 1.0)],
        fuel=[Fuel("CISO", "SUN", at("eia", "fuel_type_hourly"), 1.0)],
    )
    assert interchange_lag == timedelta(hours=60)

    fresh = series(root, settings)
    stale = series(root, settings, NOW + JUST)
    for key in [
        ("actual_load", "FR"),
        ("generation_by_type", "FR"),
        ("day_ahead_price", "FR"),
        ("region_hourly", "CISO"),
        ("fuel_type_hourly", "CISO"),
    ]:
        assert (fresh[key].status, stale[key].status) == (Status.FRESH, Status.STALE), key
    assert fresh[("actual_load", "ES")].status is Status.NO_DATA
    assert fresh[("interchange_hourly", "CISO")].status is Status.NO_DATA


def test_forecasts_and_null_values_do_not_make_a_series_fresh(
    root: str, settings: Settings
) -> None:
    write_silver(
        root,
        settings,
        region=[
            Region("CISO", "D", NOW - 10 * HOUR, 1.0),
            Region("CISO", "DF", NOW + 10 * HOUR, 1.0),
            Region("CISO", "NG", NOW - HOUR, None),
        ],
    )

    result = series(root, settings)[("region_hourly", "CISO")]

    assert (result.latest, result.status) == (NOW - 10 * HOUR, Status.STALE)


@pytest.mark.parametrize(
    ("ahead", "status"),
    [
        (30 * HOUR, Status.FRESH),
        (11 * HOUR, Status.FRESH),  # the worst normal case, just before the daily publication
        (6 * HOUR, Status.FRESH),
        (6 * HOUR - JUST, Status.STALE),
        (-HOUR, Status.STALE),
    ],
)
def test_the_day_ahead_price_has_a_lead_rule(
    root: str, settings: Settings, ahead: timedelta, status: Status
) -> None:
    write_silver(root, settings, price=[Price("ES", NOW + ahead, 1.0)])

    result = series(root, settings)[("day_ahead_price", "ES")]

    assert (result.lead, result.status, result.lag) == (True, status, -ahead)


def test_stored_weather_forecasts_do_not_hide_a_stopped_ingestion(
    root: str, settings: Settings
) -> None:
    hours = [NOW + offset * HOUR for offset in range(-48, 49)]
    write_silver(root, settings, weather=[Weather("FR", hour) for hour in hours])
    key = ("weather_hourly", "FR")
    # Nothing recorded as fetched: no data, whatever silver holds.
    assert series(root, settings)[key].status is Status.NO_DATA

    cover(root, settings, "FR", NOW - 24 * HOUR)

    result = series(root, settings)[key]
    assert (result.latest, result.status) == (NOW - 24 * HOUR, Status.STALE)


def test_weather_counts_ended_hours_only(root: str, settings: Settings) -> None:
    write_silver(
        root,
        settings,
        weather=[Weather("FR", NOW - 2 * HOUR), Weather("FR", NOW), Weather("FR", NOW + HOUR)],
    )
    cover(root, settings, "FR", NOW + HOUR)

    assert series(root, settings)[("weather_hourly", "FR")].latest == NOW - 2 * HOUR


def test_the_check_adds_no_commit(root: str, settings: Settings) -> None:
    write_silver(root, settings, weather=[Weather("FR", NOW - 2 * HOUR)])
    cover(root, settings, "FR", NOW - 2 * HOUR)
    uris = (silver_uri(root), watermarks_uri(root))
    before = [DeltaTable(uri).version() for uri in uris]

    check_freshness(root, settings, now=NOW)

    assert [DeltaTable(uri).version() for uri in uris] == before


def test_the_report(root: str, settings: Settings) -> None:
    write_silver(root, settings, load=[Load("FR", NOW - HOUR, 1.0)])

    result = report(check_freshness(root, settings, now=NOW), NOW)

    assert result["checked_at"] == NOW.isoformat()
    assert result["not_fresh"] == 19
    assert {
        "source": "entsoe",
        "dataset": "actual_load",
        "zone": "FR",
        "latest_period_start_utc": (NOW - HOUR).isoformat(),
        "lag_seconds": 3600,
        "sla_seconds": 6 * 3600,
        "rule": "max_lag",
        "status": "fresh",
    } in result["series"]  # type: ignore[operator]
