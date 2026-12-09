"""Recorded EIA fixtures: AC-3 (inclusive bounds) and AC-25 (`NG` against fuel types).

Specs/002, T6a. The fixtures were recorded on 2026-12-08 for labels `2025-01-15T19` to
`2025-01-15T21` and the respondents CISO and ERCO (`docs/sources.md`, "Recorder run (spec 002,
T4)"). What they show holds for that window and those respondents only.
"""

import json
from collections import defaultdict
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from gridcarbon.sources.eia.config import LABEL_FORMAT, RESPONDENTS
from gridcarbon.sources.eia.models import (
    ROW_MODELS,
    FuelTypeRow,
    InterchangeRow,
    RegionRow,
    Row,
    parse_envelope,
)

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "eia"
REQUESTED = ("2025-01-15T19", "2025-01-15T21")
HOUR = timedelta(hours=1)

# AC-25, amended 2026-12-09 (`requirements.md`, AC-25 and D-36): EIA publishes each fuel-type
# value as an integer MWh and rounds `NG` independently, so equality holds within 1 MWh.
AC25_TOLERANCE_MWH = 1.0

Key = tuple[str, datetime]  # (respondent, label as a UTC datetime)


def load(name: str) -> tuple[Mapping[str, str], list[Row]]:
    """One recorded page: the requested `start` and `end` labels, and its validated rows."""
    params = json.loads((FIXTURES / f"{name}.params.json").read_bytes())
    pairs = {key: value for key, value in params["params"]}
    model = ROW_MODELS[params["route"]]
    body = (FIXTURES / f"{name}.json").read_bytes()
    response = parse_envelope(body).response
    rows = [model.model_validate(row) for row in response.data]
    assert len(rows) == response.total, "the fixture must hold the whole response"
    return pairs, rows


def label(text: str) -> datetime:
    return datetime.strptime(text, LABEL_FORMAT).replace(tzinfo=UTC)


# --- AC-3 -------------------------------------------------------------------------------


def respondent_of(row: Row) -> str:
    """The configured respondent of a row: `fromba` for `interchange-data` (D-10)."""
    if isinstance(row, InterchangeRow):
        return row.fromba
    assert isinstance(row, RegionRow | FuelTypeRow)
    return row.respondent


@pytest.mark.parametrize(
    "name",
    [
        "region_data_realised_p1",
        "region_data_forecast_p1",
        "fuel_type_data_p1",
        "interchange_data_p1",
    ],
)
def test_ac3_start_and_end_are_inclusive_and_nothing_outside_is_returned(name: str) -> None:
    pairs, rows = load(name)
    assert (pairs["start"], pairs["end"]) == REQUESTED
    first, last = label(pairs["start"]), label(pairs["end"])

    by_respondent: dict[str, set[datetime]] = defaultdict(set)
    for row in rows:
        by_respondent[respondent_of(row)].add(label(row.period))

    assert set(by_respondent) == set(RESPONDENTS)
    expected = {first + HOUR * hours for hours in range(int((last - first) / HOUR) + 1)}
    for respondent, labels in by_respondent.items():
        # `start` and `end` both returned (inclusive), and no label before or after them.
        assert labels == expected, respondent


def test_ac3_covers_all_three_routes() -> None:
    names = ["region_data_realised_p1", "fuel_type_data_p1", "interchange_data_p1"]
    routes = {
        json.loads((FIXTURES / f"{name}.params.json").read_bytes())["route"] for name in names
    }
    assert routes == set(ROW_MODELS)


# --- AC-25 ------------------------------------------------------------------------------


def ng_by_key(rows: list[Row]) -> dict[Key, float]:
    result: dict[Key, float] = {}
    for row in rows:
        assert isinstance(row, RegionRow)
        if row.type == "NG":
            assert row.value is not None, "the fixture has a null NG value"
            result[(row.respondent, label(row.period))] = row.value
    return result


def fuel_sums(rows: list[Row]) -> dict[Key, float]:
    """Sum of all fuel types per (respondent, label); every value is an integer MWh."""
    sums: dict[Key, float] = defaultdict(float)
    for row in rows:
        assert isinstance(row, FuelTypeRow)
        assert row.value is not None, "the fixture has a null fuel-type value"
        assert row.value == int(row.value), "fuel-type values are integer MWh"
        sums[(row.respondent, label(row.period))] += row.value
    return dict(sums)


def ac25_failures(ng: Mapping[Key, float], sums: Mapping[Key, float]) -> list[str]:
    """Breaches of AC-25 as amended: close at L, far from every neighbour present, closest at L."""
    failures: list[str] = []
    for (respondent, at), value in sorted(ng.items()):
        where = f"{respondent} {at:%Y-%m-%dT%H}"
        if (respondent, at) not in sums:
            failures.append(f"{where}: no fuel-type sum at L")
            continue
        gap = abs(value - sums[(respondent, at)])
        if gap > AC25_TOLERANCE_MWH:
            failures.append(f"{where}: |NG - sum(L)| = {gap} MWh")
        for shift in (-HOUR, HOUR):
            neighbour = (respondent, at + shift)
            if neighbour not in sums:
                continue
            neighbour_gap = abs(value - sums[neighbour])
            if neighbour_gap <= AC25_TOLERANCE_MWH:
                failures.append(f"{where}: |NG - sum(L{shift / HOUR:+.0f}h)| = {neighbour_gap} MWh")
            if not gap < neighbour_gap:
                failures.append(f"{where}: L is not the unique closest match")
    return failures


@pytest.fixture(scope="module")
def ng() -> dict[Key, float]:
    return ng_by_key(load("region_data_realised_p1")[1])


@pytest.fixture(scope="module")
def sums() -> dict[Key, float]:
    return fuel_sums(load("fuel_type_data_p1")[1])


def shifted(sums: Mapping[Key, float], by: timedelta) -> dict[Key, float]:
    """The same sums, moved `by` later in time: a convention off by one hour."""
    return {(respondent, at + by): total for (respondent, at), total in sums.items()}


def test_ac25_ng_equals_the_fuel_type_sum_at_the_same_label(
    ng: dict[Key, float], sums: dict[Key, float]
) -> None:
    assert len(ng) == 6
    assert ac25_failures(ng, sums) == []


def test_ac25_observed_differences_are_those_recorded_in_sources_md(
    ng: dict[Key, float], sums: dict[Key, float]
) -> None:
    differences = {
        (respondent, f"{at:%H}"): int(value - sums[(respondent, at)])
        for (respondent, at), value in ng.items()
    }
    assert differences == {
        ("CISO", "19"): -1,
        ("CISO", "20"): 0,
        ("CISO", "21"): 1,
        ("ERCO", "19"): 1,
        ("ERCO", "20"): 0,
        ("ERCO", "21"): 1,
    }


def test_ac25_only_the_middle_label_has_both_neighbours(
    ng: dict[Key, float], sums: dict[Key, float]
) -> None:
    both = [
        key for key in ng if (key[0], key[1] - HOUR) in sums and (key[0], key[1] + HOUR) in sums
    ]
    assert sorted((respondent, f"{at:%H}") for respondent, at in both) == [
        ("CISO", "20"),
        ("ERCO", "20"),
    ]


@pytest.mark.parametrize("by", [HOUR, -HOUR], ids=["sums-one-hour-late", "sums-one-hour-early"])
def test_ac25_fails_when_the_fuel_types_are_one_hour_off(
    ng: dict[Key, float], sums: dict[Key, float], by: timedelta
) -> None:
    # If NG matched the fuel-type sums at L-1h or L+1h, the convention would differ by an
    # hour. Moving the sums in memory gives exactly that case, and every label must fail.
    failed = {failure.split(":")[0] for failure in ac25_failures(ng, shifted(sums, by))}
    assert failed == {f"{respondent} {at:%Y-%m-%dT%H}" for respondent, at in ng}


def test_ac25_fails_when_a_neighbour_is_within_the_tolerance(
    ng: dict[Key, float], sums: dict[Key, float]
) -> None:
    key = ("CISO", label("2025-01-15T20"))
    for shift in (-HOUR, HOUR):
        close = {**sums, (key[0], key[1] + shift): ng[key] + 1.0}
        failures = ac25_failures(ng, close)
        assert any(failure.startswith("CISO 2025-01-15T20") for failure in failures)


def test_ac25_fails_when_the_gap_at_l_exceeds_the_tolerance(
    ng: dict[Key, float], sums: dict[Key, float]
) -> None:
    key = ("ERCO", label("2025-01-15T20"))
    failures = ac25_failures(ng, {**sums, key: sums[key] + 2.0})
    assert failures == ["ERCO 2025-01-15T20: |NG - sum(L)| = 2.0 MWh"]


def test_ac25_accepts_a_gap_of_exactly_the_tolerance(
    ng: dict[Key, float], sums: dict[Key, float]
) -> None:
    key = ("ERCO", label("2025-01-15T20"))
    assert ac25_failures(ng, {**sums, key: sums[key] + AC25_TOLERANCE_MWH}) == []
