"""The rules of the gold models over hand-written silver rows (specs/005, T3 to T5).

Every expected value is worked out by hand from the rows written here and the factors of
design.md. The rows are invented: this shows what our SQL does, not that the factors or the
DE-LU price rule are right. Local lakes only; Azurite is in `test_gold_fixtures.py`.

FR-2 to FR-9, FR-15; AC-2 to AC-12.
"""

from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pytest
from dbt.adapters.duckdb.connections import DuckDBConnectionManager
from make_silver_lake import (
    HOUR,
    Fuel,
    Generation,
    Load,
    Price,
    Region,
    Weather,
    quarters,
    write_silver,
)

from gridcarbon.gold.build import DbtResult, MissingSilverTableError, run_dbt

from .gold_support import gold_settings, hour, query, zone_hours

pytestmark = pytest.mark.integration


def day(month: int, number: int, at: int = 0) -> datetime:
    return datetime(2026, month, number, at, tzinfo=UTC)


BUILT_AT = day(6, 10, 2)  # D-23: weather of 06-10 00:00 and 01:00 has ended, 02:00 has not


def build(directory: Path, root: str, now: datetime = BUILT_AT) -> tuple[DbtResult, Path]:
    database = directory / "gold.duckdb"
    with pytest.MonkeyPatch.context() as patch:
        settings = gold_settings(patch)
        return run_dbt("build", root, settings, database, now=now), database


def lake(directory: Path, **rows: object) -> str:
    root = (directory / "lake").as_uri()
    with pytest.MonkeyPatch.context() as patch:
        write_silver(root, gold_settings(patch), **rows)  # type: ignore[arg-type]
    return root


def generation(
    zone: str, psr_type: str, start: datetime, *values: float, direction: str = "generation"
) -> list[Generation]:
    """`PT15M` intervals of one hour from its first quarter; fewer than four leave it partial."""
    return [
        Generation(zone, psr_type, at, value, direction)
        for at, value in zip(quarters(start), values, strict=False)
    ]


def flat(zone: str, psr_type: str, start: datetime, value: float) -> list[Generation]:
    return [Generation(zone, psr_type, start, value, resolution="PT60M")]


# --- AC-3 to AC-6, storage: FR and ES -------------------------------------------------------

QUARTER_DAY = day(3, 1)  # FR: interval arithmetic
SWITCH = day(3, 2)  # FR: a code changes direction within an hour
MISSING = day(3, 3)  # ES: a code missing from one hour
STORAGE_GAP = day(3, 4)  # ES: a storage code missing from one hour
MIX = day(3, 5)  # ES: coal, wind, oil, waste, storage
ZERO = day(3, 6)  # ES: nothing generated


def _interval_rows() -> list[Generation]:
    h0, h1, h2, h3, h4 = (QUARTER_DAY + index * HOUR for index in range(5))
    return [
        *generation("FR", "B04", h0, 100, 200, 300, 400),
        *generation("FR", "B04", h1, 100, 200, 300),  # three quarters
        *generation("FR", "B04", h2, 10, 20, 30, 40),  # full at PT15M and at PT60M
        *flat("FR", "B04", h2, 999),
        *generation("FR", "B04", h3, 10, 20),  # partial at PT15M, full at PT60M
        *flat("FR", "B04", h3, 77),
        Generation("FR", "B04", h4, 10, resolution="PT30M"),
        Generation("FR", "B04", h4 + HOUR / 2, 30, resolution="PT30M"),
    ]


def _generation_rows() -> list[Generation]:
    rows = _interval_rows()
    # AC-5: consumption in the first half, generation in the second.
    rows += generation("FR", "B04", SWITCH, 100, 100, 100, 100)
    rows += generation("FR", "B11", SWITCH, 500, 500, direction="consumption")
    rows += [
        Generation("FR", "B11", at, value)
        for at, value in zip(list(quarters(SWITCH))[2:], (40.0, 80.0), strict=True)
    ]
    # AC-6: coal is there in hour 0 and missing from hour 1.
    rows += flat("ES", "B04", MISSING, 100) + flat("ES", "B04", MISSING + HOUR, 200)
    rows += flat("ES", "B05", MISSING, 50)
    # Storage is missing from hour 1: nothing is blanked.
    rows += flat("ES", "B04", STORAGE_GAP, 100) + flat("ES", "B04", STORAGE_GAP + HOUR, 200)
    rows += flat("ES", "B10", STORAGE_GAP, 60) + flat("ES", "B25", STORAGE_GAP, 5)
    # AC-7.
    for psr_type, value in (("B05", 100), ("B19", 200), ("B06", 50), ("B17", 30), ("B10", 70)):
        rows += flat("ES", psr_type, MIX, value)
    rows += [Generation("ES", "B10", MIX, 40, "consumption", "PT60M")]
    rows += flat("ES", "B04", ZERO, 0)
    return rows


# --- AC-8, AC-9, AC-10 ----------------------------------------------------------------------

NEGATIVE = day(3, 1)  # CISO
DEMAND_PRICE = day(3, 8)
WEATHER_DAY = day(6, 10)


def _load_rows() -> list[Load]:
    h0, h1, h2, h3 = (QUARTER_DAY + index * HOUR for index in range(4))

    def load(start: datetime, *values: float) -> list[Load]:
        return [Load("FR", at, value) for at, value in zip(quarters(start), values, strict=False)]

    return [
        *load(h0, 100, 200, 300, 400),
        *load(h1, 100, 200, 300),
        *load(h2, 10, 10, 10, 10),
        Load("FR", h2, 999, "PT60M"),
        *load(h3, 10, 20),
        Load("FR", h3, 77, "PT60M"),
    ]


def _price_rows() -> list[Price]:
    at = list(quarters(DEMAND_PRICE))
    return [
        *(Price("DE-LU", t, v, "1") for t, v in zip(at, (10, 20, 30, 40), strict=True)),
        *(Price("DE-LU", t, 1000, "2") for t in at),
        *(Price("FR", t, -5) for t in at),  # negative prices are real
        Price("ES", DEMAND_PRICE, 42, resolution="PT60M"),
        Price("DE-LU", DEMAND_PRICE + HOUR, 1000, "2", "PT60M"),  # no sequence 1: no row
    ]


def _fuel_rows() -> list[Fuel]:
    return [
        Fuel("CISO", "NG", NEGATIVE, 100),
        Fuel("CISO", "SUN", NEGATIVE, -50),
        Fuel("CISO", "NG", NEGATIVE + HOUR, None),
        Fuel("CISO", "SUN", NEGATIVE + HOUR, 10),
        *(Fuel("CISO", "NG", WEATHER_DAY + index * HOUR, 1) for index in range(3)),
    ]


@pytest.fixture(scope="module")
def built(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Path]:
    """One build holding every case that a good build can show; the database."""
    directory = tmp_path_factory.mktemp("rules")
    score_fuel, score_generation, score_price = _score_rows()
    root = lake(
        directory,
        generation=_generation_rows() + score_generation,
        load=_load_rows(),
        price=_price_rows() + score_price,
        fuel=_fuel_rows() + score_fuel,
        region=[
            Region("CISO", "D", DEMAND_PRICE, 500),
            Region("CISO", "DF", DEMAND_PRICE, 999),
            Region("CISO", "DF", DEMAND_PRICE + HOUR, 999),
            Region("CISO", "NG", DEMAND_PRICE + 2 * HOUR, 999),
        ],
        weather=[
            Weather("CISO", WEATHER_DAY + index * HOUR, (20 + index, 1, 2, 3, 4))
            for index in range(3)
        ],
    )
    result, database = build(directory, root)
    assert result.success, (result.error, result.failures())
    yield database


def test_hourly_values_use_the_finest_resolution_that_covers_the_hour(built: Path) -> None:
    rows = zone_hours(built, "generation_mwh", "demand_mwh", "carbon_intensity_g_per_kwh")
    fr = [rows["FR", hour(QUARTER_DAY + index * HOUR)] for index in range(4)]
    assert fr == [
        (250.0, 250.0, 490.0),  # (100+200+300+400)/4
        (None, None, None),  # three quarters: the row is there, nothing is imputed
        (25.0, 10.0, 490.0),  # PT15M over PT60M
        (77.0, 77.0, 490.0),  # PT60M, as PT15M is partial
    ]
    assert rows["FR", hour(QUARTER_DAY + 4 * HOUR)][0] == 20.0  # two PT30M: (10+30)/2


def test_a_change_of_direction_leaves_the_hour_complete(built: Path) -> None:
    # hydro = (40 + 80) / 4; its consumption quarters count as 0.
    assert zone_hours(built, "generation_mwh")["FR", hour(SWITCH)] == (130.0,)
    sql = (
        "select generation_mwh from fct_generation_hourly where zone = 'FR' "
        "and energy_source = 'hydro' and date_trunc('day', hour_utc) = '2026-03-02'"
    )
    assert query(built, sql) == [(30.0,)]


def test_a_missing_series_blanks_the_hour_and_the_hour_is_counted(built: Path) -> None:
    columns = (
        "generation_mwh",
        "carbon_intensity_g_per_kwh",
        "renewable_share_pct",
        "factor_coverage_pct",
    )
    rows = zone_hours(built, *columns)
    # hour 0: (100*490 + 50*820) / 150 = 600
    assert rows["ES", hour(MISSING)] == (150.0, 600.0, 0.0, 100.0)
    assert rows["ES", hour(MISSING + HOUR)] == (None, None, None, None)
    by_source = query(
        built,
        "select energy_source, generation_mwh from fct_generation_hourly "
        "where zone = 'ES' and hour_utc = '2026-03-03 01:00:00+00' order by 1",
    )
    assert by_source == [("coal", None), ("gas", 200.0)]
    counted = query(
        built,
        "select zone, count(*) from int_zone_hours where is_incomplete "
        "and hour_utc < '2026-04-01' group by zone order by zone",
    )
    # CISO 03-01 01:00 (null value), ES 03-03 01:00, FR 03-01 01:00.
    assert counted == [("CISO", 1), ("ES", 1), ("FR", 1)]


def test_a_missing_storage_series_blanks_nothing(built: Path) -> None:
    rows = zone_hours(built, "generation_mwh", "carbon_intensity_g_per_kwh")
    assert rows["ES", hour(STORAGE_GAP)] == (100.0, 490.0)
    assert rows["ES", hour(STORAGE_GAP + HOUR)] == (200.0, 490.0)
    storage = query(
        built,
        "select strftime(hour_utc, '%H'), generation_mwh from fct_generation_hourly "
        "where zone = 'ES' and energy_source = 'storage' "
        "and date_trunc('day', hour_utc) = '2026-03-04' order by 1",
    )
    assert storage == [("00", 65.0), ("01", None)]  # its own rows still say what is missing


def test_intensity_share_and_coverage_of_a_known_mix(built: Path) -> None:
    columns = (
        "generation_mwh",
        "carbon_intensity_g_per_kwh",
        "renewable_share_pct",
        "factor_coverage_pct",
    )
    # coal 100, wind 200, oil 50, waste 30; 70 of storage discharge and 40 of pumping left out.
    # total = 380; with a factor = 350; emissions = 100*820 + 200*11 + 50*840 = 126200
    assert zone_hours(built, *columns)["ES", hour(MIX)] == (
        380.0,
        360.571429,  # 126200 / 350
        52.631579,  # 100 * 200 / 380
        92.105263,  # 100 * 350 / 380
    )
    assert zone_hours(built, *columns)["ES", hour(ZERO)] == (0.0, None, None, None)


def test_a_negative_eia_value_counts_as_zero(built: Path) -> None:
    rows = zone_hours(built, "generation_mwh", "renewable_share_pct", "carbon_intensity_g_per_kwh")
    assert rows["CISO", hour(NEGATIVE)] == (100.0, 0.0, 490.0)
    assert rows["CISO", hour(NEGATIVE + HOUR)] == (None, None, None)


def test_demand_and_price(built: Path) -> None:
    rows = zone_hours(built, "demand_mwh", "price_eur_per_mwh", "score_basis")
    at = hour(DEMAND_PRICE)
    assert rows["DE-LU", at] == (None, 25.0, "carbon_price")  # sequence 1 only
    assert rows["FR", at] == (None, -5.0, "carbon_price")
    assert rows["ES", at] == (None, 42.0, "carbon_price")
    assert rows["CISO", at] == (500.0, None, "carbon")  # not the forecast
    # A forecast, a `NG` row or another sequence alone makes no row.
    for zone, offset in (("CISO", 1), ("CISO", 2), ("DE-LU", 1)):
        assert (zone, hour(DEMAND_PRICE + offset * HOUR)) not in rows


def test_weather_only_for_hours_that_had_ended(built: Path) -> None:
    rows = zone_hours(built, "temperature_2m", "cloud_cover")
    assert [rows["CISO", hour(WEATHER_DAY + index * HOUR)] for index in range(3)] == [
        (20.0, 4.0),
        (21.0, 4.0),  # ended exactly at the build time
        (None, None),
    ]


# --- AC-11: the score -----------------------------------------------------------------------

US_SCORE = day(4, 1)  # ERCO
EU_SCORE = day(5, 1)  # DE-LU


def _gas_share(index: int) -> int:
    """MWh of gas out of 100 (the rest nuclear): intensity grows with it."""
    return {23: 25, 24: 100, 25: 1, 27: 30, 720: 21}.get(index, index + 20)


def _score_rows() -> tuple[list[Fuel], list[Generation], list[Price]]:
    fuel: list[Fuel] = []
    for index in (*range(28), 720):
        at = US_SCORE + index * HOUR
        gas = _gas_share(index)
        fuel.append(Fuel("ERCO", "NUC", at, 100 - gas))
        fuel.append(Fuel("ERCO", "NG", at, None if index == 26 else gas))

    generation_rows: list[Generation] = []
    price: list[Price] = []
    for index in range(26):
        at = EU_SCORE + index * HOUR
        gas = 25 if index >= 23 else index + 20
        generation_rows += flat("DE-LU", "B04", at, gas) + flat("DE-LU", "B14", at, 100 - gas)
        if index != 24:  # an hour without a price
            value = {23: 10.5, 25: -1.0}.get(index, float(index))
            price.append(Price("DE-LU", at, value, "1", "PT60M"))
    return fuel, generation_rows, price


def test_the_us_score_ranks_carbon_over_the_trailing_30_days(built: Path) -> None:
    rows = zone_hours(built, "clean_cheap_window_score", "score_basis")

    def score(index: int) -> object:
        value, basis = rows["ERCO", hour(US_SCORE + index * HOUR)]
        assert basis == "carbon"
        return value

    assert [score(index) for index in range(23)] == [None] * 23  # fewer than 24 values
    assert score(23) == 0.782609  # 24 values, 5 smaller: 1 - 5/23
    assert score(24) == 0.0  # the largest
    assert score(25) == 1.0  # the smallest
    assert score(26) is None  # no intensity
    # 27 values (hour 26 has none); 30 MWh of gas has above it: 1 (hour 25) and 20..29 of
    # hours 0..9 and 25 of hour 23, 12 smaller: 1 - 12/26.
    assert score(27) == 0.538462
    # 720 hours after hour 0, which has left the window: hours 1..25, 27 and itself make 27
    # values, one smaller (the 1 of hour 25). With hour 0 (20 MWh) there would be two.
    assert score(720) == 0.961538  # 1 - 1/26


def test_the_eu_score_ranks_carbon_and_price(built: Path) -> None:
    rows = zone_hours(built, "clean_cheap_window_score", "score_basis")

    def score(index: int) -> object:
        value, basis = rows["DE-LU", hour(EU_SCORE + index * HOUR)]
        assert basis == "carbon_price"
        return value

    assert score(22) is None  # 23 values
    # carbon: 5 of 23 other values smaller; price 10.5: 11 smaller (0..10).
    assert score(23) == 0.652174  # 1 - (5/23 + 11/23) / 2
    assert score(24) is None  # no price
    # hour 25 (25 MWh, price -1): 26 carbon values (hour 24 has one), 5 smaller of 25 others;
    # price the smallest.
    assert score(25) == 0.9  # 1 - (5/25 + 0) / 2


# --- AC-2, AC-12, FR-15: builds that must fail ----------------------------------------------

BAD = day(3, 1)


def test_an_unmapped_code_fails_the_build_and_is_named(tmp_path: Path) -> None:
    root = lake(
        tmp_path,
        fuel=[Fuel("CISO", "NG", BAD, 1), Fuel("CISO", "SYS", BAD, 1)],
        generation=[*flat("FR", "B04", BAD, 1), *flat("FR", "B26", BAD, 1)],
    )

    result, database = build(tmp_path, root)

    assert not result.success
    messages = " ".join(node.message or "" for node in result.failures())
    assert "unmapped eia code: SYS" in messages
    assert "unmapped entsoe code: B26" in messages
    gold = "select table_name from information_schema.tables where table_name like 'fct_%'"
    assert query(database, gold) == []


@pytest.mark.parametrize(
    ("rows", "failing"),
    [
        (
            {
                "fuel": [Fuel("CISO", "NG", BAD, 1)],
                "region": [Region("CISO", "D", BAD, 1), Region("CISO", "D", BAD, 2)],
            },
            "unique_combination_fct_zone_hourly",
        ),
        (
            {"load": [Load("FR", BAD, -1, "PT60M")]},
            "accepted_range_fct_zone_hourly_demand_mwh",
        ),
        (
            {"load": [Load("XX", BAD, 1, "PT60M")]},
            "relationships_fct_zone_hourly_zone",
        ),
    ],
    ids=["duplicate-key", "out-of-range", "unknown-zone"],
)
def test_bad_data_fails_a_test(tmp_path: Path, rows: dict[str, object], failing: str) -> None:
    result, _ = build(tmp_path, lake(tmp_path, **rows))

    assert not result.success
    assert any(failing in node.unique_id for node in result.failures()), result.failures()


def test_a_missing_silver_table_is_named_before_dbt_runs(tmp_path: Path) -> None:
    with pytest.raises(MissingSilverTableError) as error:
        build(tmp_path, (tmp_path / "empty").as_uri())

    assert "eia/region_hourly" in str(error.value)
    assert "openmeteo/weather_hourly" in str(error.value)
    assert "interchange" not in str(error.value)
    assert not (tmp_path / "gold.duckdb").exists()


def test_every_dbt_test_fails_on_data_that_breaks_it(tmp_path: Path) -> None:
    """T5: each test seen failing once. The good tables are replaced by broken copies."""
    start = day(3, 1)
    root = lake(
        tmp_path,
        fuel=[Fuel("CISO", "NG", start, 1)],
        load=[Load("FR", start, 1, "PT60M")],
        generation=flat("FR", "B04", start, 1),
        price=[Price("FR", start, 1, resolution="PT60M")],
        region=[Region("CISO", "D", start, 1)],
    )
    result, database = build(tmp_path, root)
    assert result.success, (result.error, result.failures())

    _break_every_relation(database)
    with pytest.MonkeyPatch.context() as patch:
        broken = run_dbt("test", root, gold_settings(patch), database, now=BUILT_AT)
    DuckDBConnectionManager.close_all_connections()  # type: ignore[no-untyped-call]

    tests = [node for node in result.nodes if node.unique_id.startswith("test.")]
    assert len(broken.nodes) == len(tests) == 57
    assert [node.unique_id for node in broken.nodes if node.status == "pass"] == []


def _break_every_relation(database: Path) -> None:
    """Give every tested relation rows that are null, unknown, out of range and duplicated."""
    bad: dict[str, dict[str, object]] = {
        "energy_sources": {},
        "source_codes": {"source_system": "x", "energy_source": "x"},
        "zones": {"region": "x"},
        "stg_eia__region_hourly": {"units": "x"},
        "stg_eia__fuel_type_hourly": {"units": "x", "fueltype": "x"},
        "stg_entsoe__actual_load": {"units": "x", "resolution": "x"},
        "stg_entsoe__day_ahead_price": {"units": "x", "resolution": "x"},
        "stg_entsoe__generation_by_type": {
            "units": "x",
            "resolution": "x",
            "direction": "x",
            "psr_type": "x",
        },
        "dim_zone": {"zone": "x", "region": "x", "source_system": "x"},
        "dim_energy_source": {"factor_g_per_kwh": -1},
        "fct_generation_hourly": {"zone": "y", "energy_source": "x", "generation_mwh": -1},
        "fct_zone_hourly": {
            "zone": "y",  # not the "x" added to dim_zone
            "score_basis": "x",
            "generation_mwh": -1,
            "factor_coverage_pct": 101,
            "carbon_intensity_g_per_kwh": 1001,
            "renewable_share_pct": 101,
            "demand_mwh": -1,
            "clean_cheap_window_score": 2,
        },
    }
    with duckdb.connect(str(database)) as connection:
        kinds = dict(
            connection.execute(
                "select table_name, table_type from information_schema.tables"
            ).fetchall()
        )
        for name, values in bad.items():
            columns = [str(row[0]) for row in connection.execute(f"describe {name}").fetchall()]
            # A copy without constraints: the whole table twice (duplicate keys), one row of
            # nulls and one row of bad values.
            connection.execute(f"create table broken as select * from {name}")  # noqa: S608
            connection.execute("insert into broken select * from broken")
            connection.execute("insert into broken default values")
            if values:
                connection.execute(
                    f"insert into broken ({', '.join(values)}) "  # noqa: S608
                    f"values ({', '.join('?' for _ in values)})",
                    list(values.values()),
                )
            assert set(values) <= set(columns), name
            kind = "view" if kinds[name] == "VIEW" else "table"
            connection.execute(f"drop {kind} {name}")
            connection.execute(f"alter table broken rename to {name}")
