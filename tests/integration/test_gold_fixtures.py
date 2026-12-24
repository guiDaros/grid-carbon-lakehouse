"""Gold built over a lake ingested from the recorded fixtures, local and Azurite (specs/005).

The lake comes from the real ingestion code of the three sources with HTTP mocked by respx
(`make_silver_lake.ingest_fixtures`). The fixtures are of different dates (EIA 2025-01-15,
ENTSO-E 2026-12-15, weather from 2026-12-18): the weather is moved three days back in memory.

The expected values of one EU hour and one US hour are worked out here from the fixture files,
with a reader and factors of this module, not the pipeline's parsers or seeds.

T2, T5; NFR-3, NFR-6.
"""

import json
import logging
import secrets
import xml.etree.ElementTree as ET
from collections import defaultdict
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import structlog
from make_silver_lake import FIXTURES, RUN_AT, ingest_fixtures, recorded_weather

from gridcarbon.gold.build import run_dbt
from gridcarbon.storage import delta_storage_options

from .gold_support import gold_settings, query, zone_hours

pytestmark = pytest.mark.integration

EU_HOUR = datetime(2026, 12, 15, 23, tzinfo=UTC)  # the 24th hour with a value: it has a score
US_HOUR = datetime(2025, 1, 15, 18, tzinfo=UTC)  # EIA labels it by its end, `2025-01-15T19`
HOUR = timedelta(hours=1)

# design.md, "Emission factors", for the codes of the two hours; `None`: no factor.
EIA_FACTORS = {
    "COL": 820,
    "NG": 490,
    "NUC": 12,
    "OIL": 840,
    "OTH": None,
    "SUN": 48,
    "WAT": 24,
    "WND": 11,
}
EIA_STORAGE = {"BAT", "PS", "UES", "OES"}
EIA_RENEWABLE = {"SUN", "WAT", "WND"}
ENTSOE_FACTORS = {
    "B01": 230,
    "B02": 820,
    "B03": None,
    "B04": 490,
    "B05": 820,
    "B06": 840,
    "B07": None,
    "B08": None,
    "B09": 38,
    "B11": 24,
    "B12": 24,
    "B13": 17,
    "B14": 12,
    "B15": None,
    "B16": 48,
    "B17": None,
    "B18": 12,
    "B19": 11,
    "B20": None,
}
ENTSOE_STORAGE = {"B10", "B25"}
ENTSOE_RENEWABLE = {"B01", "B09", "B11", "B12", "B13", "B15", "B16", "B18", "B19"}


@dataclass(frozen=True)
class Built:
    root: str
    database: Path


@pytest.fixture(autouse=True)
def restored_logging() -> Iterator[None]:
    """Ingestion and dbt may add handlers to the root logger."""
    root = logging.getLogger()
    handlers, level = list(root.handlers), root.level
    yield
    root.handlers = handlers
    root.setLevel(level)
    structlog.reset_defaults()


@pytest.fixture(scope="module", params=["local", "az"])
def built(
    request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[Built]:
    directory = tmp_path_factory.mktemp("fixtures")
    if request.param == "az":
        root = f"{request.getfixturevalue('azurite_root')}/{secrets.token_hex(8)}"
    else:
        root = (directory / "lake").as_uri()
    database = directory / "gold.duckdb"
    with pytest.MonkeyPatch.context() as patch:
        settings = gold_settings(patch)
        ingest_fixtures(root, settings)
        result = run_dbt("build", root, settings, database, now=RUN_AT)
    assert result.success, (result.error, result.failures())
    yield Built(root, database)


# --- the fixtures, read independently of the pipeline ----------------------------------------


def entsoe_hours(name: str) -> dict[tuple[str, datetime], float]:
    """`(psr type or sequence, hour)` -> mean of its quarters, from one recorded document.

    Every series is `PT15M` with curve `A03`: a position that is left out repeats the one
    before. Consumption series (out domain) of a generation document are skipped.
    """
    root = ET.fromstring((FIXTURES / "entsoe" / f"{name}.xml").read_bytes())  # noqa: S314
    namespace = {"e": root.tag.partition("}")[0].removeprefix("{")}
    quarters: dict[tuple[str, datetime], list[float]] = defaultdict(list)
    for series in root.findall("e:TimeSeries", namespace):
        consumption = series.find("e:outBiddingZone_Domain.mRID", namespace) is not None
        if name.startswith("generation") and consumption:
            continue
        label = series.findtext("e:MktPSRType/e:psrType", "", namespace) or series.findtext(
            "e:classificationSequence_AttributeInstanceComponent.position", "", namespace
        )
        for period in series.findall("e:Period", namespace):
            assert period.findtext("e:resolution", None, namespace) == "PT15M"
            start, end = (
                datetime.strptime(
                    period.findtext(f"e:timeInterval/e:{edge}", "", namespace), "%Y-%m-%dT%H:%MZ"
                ).replace(tzinfo=UTC)
                for edge in ("start", "end")
            )
            points: dict[int, float] = {}
            for point in period.findall("e:Point", namespace):
                value = point.findtext("e:quantity", None, namespace) or point.findtext(
                    "e:price.amount", None, namespace
                )
                assert value is not None
                points[int(point.findtext("e:position", "0", namespace))] = float(value)
            current = 0.0
            for position in range(1, (end - start) // (HOUR / 4) + 1):
                current = points.get(position, current)
                at = start + (position - 1) * HOUR / 4
                quarters[label, at.replace(minute=0)].append(current)
    return {key: sum(values) / len(values) for key, values in quarters.items() if len(values) == 4}


def mix(
    values: dict[str, float],
    factors: dict[str, int | None],
    storage: set[str],
    renewable: set[str],
) -> tuple[float, float, float, float]:
    """Generation, intensity, renewable share and factor coverage of one zone-hour (D-3, D-13)."""
    used = {code: max(value, 0.0) for code, value in values.items() if code not in storage}
    total = sum(used.values())
    with_factor = sum(value for code, value in used.items() if factors[code] is not None)
    emissions = sum(value * (factors[code] or 0) for code, value in used.items())
    return (
        total,
        emissions / with_factor,
        100 * sum(value for code, value in used.items() if code in renewable) / total,
        100 * with_factor / total,
    )


def eu_mix(zone: str, at: datetime) -> tuple[float, float, float, float]:
    hours = entsoe_hours(f"generation_by_type_{zone}")
    values = {code: value for (code, hour_), value in hours.items() if hour_ == at}
    return mix(values, ENTSOE_FACTORS, ENTSOE_STORAGE, ENTSOE_RENEWABLE)


def smaller_share(history: list[float], current: float) -> float:
    """D-21's percentile rank of `current` within `history`, which holds it."""
    return sum(value < current for value in history) / (len(history) - 1)


# --- the checks ------------------------------------------------------------------------------


def test_row_counts_and_no_incomplete_hour(built: Built) -> None:
    counts = {
        name: query(built.database, f"select count(*) from {name}")[0][0]  # noqa: S608
        for name in ("dim_zone", "dim_energy_source", "fct_zone_hourly", "fct_generation_hourly")
    }
    # fct_zone_hourly: 3 hours for CISO and ERCO; per EU zone the 48 hours of price
    # (14T23 to 16T22), of which the 24 of 12-15 also have load and generation.
    # fct_generation_hourly: energy sources per zone x hours: CISO 8 x 3, ERCO 8 x 3 (`BAT` and
    # `UES` are both storage), and for the EU zones 24 x (DE-LU 14, FR 11, ES 18).
    assert counts == {
        "dim_zone": 5,
        "dim_energy_source": 19,
        "fct_zone_hourly": 2 * 3 + 3 * 48,
        "fct_generation_hourly": 3 * 8 + 3 * 8 + 24 * (14 + 11 + 18),
    }
    per_zone = query(
        built.database,
        "select zone, count(*), count(generation_mwh), count(demand_mwh), "
        "count(price_eur_per_mwh), count(temperature_2m), count(clean_cheap_window_score) "
        "from fct_zone_hourly group by zone order by zone",
    )
    assert per_zone == [
        ("CISO", 3, 3, 3, 0, 0, 0),
        ("DE-LU", 48, 24, 24, 48, 24, 1),
        ("ERCO", 3, 3, 3, 0, 0, 0),
        ("ES", 48, 24, 24, 48, 24, 1),
        ("FR", 48, 24, 24, 48, 24, 1),
    ]
    assert query(built.database, "select count(*) from int_zone_hours where is_incomplete") == [
        (0,)
    ]


@pytest.mark.parametrize("zone", ["DE-LU", "FR", "ES"])
def test_an_eu_hour(built: Built, zone: str) -> None:
    name = zone.lower().replace("-", "_")
    generation, intensity, renewable, coverage = eu_mix(name, EU_HOUR)
    sequence = "1" if zone == "DE-LU" else ""
    demand = entsoe_hours(f"actual_load_{name}")["", EU_HOUR]
    prices = entsoe_hours(f"day_ahead_price_{name}")
    price = prices[sequence, EU_HOUR]

    # The score, over the 24 hours of intensity of 12-15 and the 25 of price from 14T23.
    day_hours = [EU_HOUR - index * HOUR for index in range(24)]
    carbon_history = [eu_mix(name, at)[1] for at in day_hours]
    price_history = [prices[sequence, at] for at in (*day_hours, EU_HOUR - 24 * HOUR)]
    score = 1 - (smaller_share(carbon_history, intensity) + smaller_share(price_history, price)) / 2

    weather = recorded_weather(zone)
    at = EU_HOUR + timedelta(days=3)  # the shift of the fake
    expected_weather = [
        weather[at][variable]
        for variable in ("temperature_2m", "wind_speed_10m", "wind_speed_100m")
    ]
    # Radiation is the mean of the preceding hour, so the source time is the end of the hour.
    expected_weather.append(weather[at + HOUR]["shortwave_radiation"])
    expected_weather.append(weather[at]["cloud_cover"])

    row = zone_hours(
        built.database,
        "generation_mwh",
        "carbon_intensity_g_per_kwh",
        "renewable_share_pct",
        "factor_coverage_pct",
        "demand_mwh",
        "price_eur_per_mwh",
        "clean_cheap_window_score",
        "temperature_2m",
        "wind_speed_10m",
        "wind_speed_100m",
        "shortwave_radiation",
        "cloud_cover",
    )[zone, "2026-12-15T23"]

    assert row == pytest.approx(
        (generation, intensity, renewable, coverage, demand, price, score, *expected_weather),
        abs=1e-6,
    )


@pytest.mark.parametrize(
    ("zone", "values", "demand"),
    [
        # Typed from `fuel_type_data_p1.json` and `region_data_realised_p1.json`, so that the
        # arithmetic can be followed; checked against the files below.
        (
            "CISO",
            {"COL": -1, "NG": 11244, "NUC": 2269, "OIL": 46, "OTH": -3854, "SUN": 13357,
             "WAT": 1063, "WND": 1155},
            26712,
        ),
        (
            "ERCO",
            {"BAT": 189, "COL": 10071, "NG": 19206, "NUC": 5122, "OTH": 55, "SUN": 14579,
             "UES": -1443, "WAT": 0, "WND": 3673},
            51424,
        ),
    ],
)  # fmt: skip
def test_a_us_hour(built: Built, zone: str, values: dict[str, float], demand: float) -> None:
    def recorded(name: str, key: str) -> dict[str, float]:
        body = json.loads((FIXTURES / "eia" / f"{name}_p1.json").read_bytes())
        return {
            row[key]: float(row["value"])
            for row in body["response"]["data"]
            if (row["respondent"], row["period"]) == (zone, "2025-01-15T19")
        }

    assert recorded("fuel_type_data", "fueltype") == values
    assert recorded("region_data_realised", "type")["D"] == demand

    generation, intensity, renewable, coverage = mix(
        values, EIA_FACTORS, EIA_STORAGE, EIA_RENEWABLE
    )
    if zone == "CISO":
        # Negative COL and OTH count as 0.
        assert generation == 11244 + 2269 + 46 + 13357 + 1063 + 1155 == 29134
        emissions = 11244 * 490 + 2269 * 12 + 46 * 840 + 13357 * 48 + 1063 * 24 + 1155 * 11
        assert intensity == emissions / 29134
        assert coverage == 100
    else:
        # BAT and UES are storage; OTH has no factor.
        assert generation == 10071 + 19206 + 5122 + 55 + 14579 + 0 + 3673 == 52706
        assert coverage == 100 * (52706 - 55) / 52706

    row = zone_hours(
        built.database,
        "generation_mwh",
        "carbon_intensity_g_per_kwh",
        "renewable_share_pct",
        "factor_coverage_pct",
        "demand_mwh",
        "price_eur_per_mwh",
        "clean_cheap_window_score",
        "score_basis",
    )[zone, "2025-01-15T18"]

    assert row[:5] == pytest.approx((generation, intensity, renewable, coverage, demand), abs=1e-6)
    assert row[5:] == (None, None, "carbon")  # no US price; 3 values are fewer than 24


def test_no_credential_in_what_the_build_wrote(built: Built) -> None:
    """NFR-3: database, dbt logs and target."""
    written = [path for path in built.database.parent.rglob("*") if path.is_file()]
    written = [path for path in written if "lake" not in path.parts]
    assert any(path.name == "dbt.log" for path in written)
    assert any(path.name == "manifest.json" for path in written)
    if not built.root.startswith("az://"):
        return
    with pytest.MonkeyPatch.context() as patch:
        options = delta_storage_options(built.root, gold_settings(patch)).get_secret_value()
    key = options["account_key"].encode()
    assert [path.name for path in written if key in path.read_bytes()] == []
