"""EIA parser (specs/002, T6b): FR-6, FR-7, FR-9, AC-12 (partial), AC-18 (partial)."""

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

from gridcarbon.sources.eia.client import Page
from gridcarbon.sources.eia.models import EnvelopeError
from gridcarbon.sources.eia.parser import ParsedChunk, parse_chunk, period_start_utc
from gridcarbon.sources.eia.tables import record_hash, value_hash

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "eia"
UNITS = "megawatthours"


def fixture_page(name: str, offset: int = 0) -> Page:
    return Page(offset, (FIXTURES / f"{name}.json").read_bytes())


def page(rows: list[dict[str, object]], offset: int = 0) -> Page:
    body = {"response": {"total": str(len(rows)), "data": rows}}
    return Page(offset, json.dumps(body).encode())


def region(
    period: str = "2025-01-15T19",
    value: object = "100",
    units: object = UNITS,
    type_: str = "D",
    respondent: str = "CISO",
) -> dict[str, object]:
    return {
        "period": period,
        "respondent": respondent,
        "respondent-name": "California Independent System Operator",
        "type": type_,
        "type-name": "Demand",
        "value": value,
        "value-units": units,
    }


# --- fixtures ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("route", "names", "count"),
    [
        ("region-data", ["region_data_realised_p1"], 12),
        ("region-data", ["region_data_forecast_p1"], 6),
        ("fuel-type-data", ["fuel_type_data_p1"], 51),
        ("interchange-data", ["interchange_data_p1"], 39),
        ("fuel-type-data", [f"fuel_type_data_paged_p{n}" for n in range(1, 7)], 51),
        ("interchange-data", [f"interchange_data_paged_p{n}" for n in range(1, 5)], 39),
    ],
)
def test_every_recorded_row_parses_and_counts_match_sources_md(
    route: str, names: list[str], count: int
) -> None:
    pages = [fixture_page(name, offset=10 * index) for index, name in enumerate(names)]
    result = parse_chunk(route, pages)
    assert result.rows_read == count
    assert len(result.silver) == count
    assert result.quarantine == ()


def test_paged_and_single_page_fixtures_give_the_same_silver_rows() -> None:
    single = parse_chunk("fuel-type-data", [fixture_page("fuel_type_data_p1")])
    paged = parse_chunk(
        "fuel-type-data",
        [fixture_page(f"fuel_type_data_paged_p{n}", 10 * (n - 1)) for n in range(1, 7)],
    )
    assert sorted(single.silver, key=lambda r: (r.facets, r.period_start_utc)) == sorted(
        paged.silver, key=lambda r: (r.facets, r.period_start_utc)
    )


def test_label_19_becomes_18_utc_and_every_period_is_aware_utc() -> None:
    result = parse_chunk("region-data", [fixture_page("region_data_realised_p1")])
    periods = {row.period_start_utc for row in result.silver}
    assert periods == {datetime(2025, 1, 15, hour, tzinfo=UTC) for hour in (18, 19, 20)}
    assert all(row.period_start_utc.utcoffset() is not None for row in result.silver)


def test_the_first_recorded_row_has_the_expected_content() -> None:
    result = parse_chunk("region-data", [fixture_page("region_data_realised_p1")])
    first = result.silver[0]
    assert first.route == "region-data"
    assert first.facets == ("CISO", "D")
    assert first.period_start_utc == datetime(2025, 1, 15, 18, tzinfo=UTC)
    assert first.value == 26712.0
    assert first.units == UNITS
    assert first.value_hash == value_hash(26712.0, UNITS)
    assert not first.is_forecast


def test_forecast_rows_are_flagged_and_realised_rows_are_not() -> None:
    forecast = parse_chunk("region-data", [fixture_page("region_data_forecast_p1")])
    realised = parse_chunk("region-data", [fixture_page("region_data_realised_p1")])
    assert all(row.is_forecast for row in forecast.silver)
    assert not any(row.is_forecast for row in realised.silver)


def test_the_facets_follow_the_route() -> None:
    fuel = parse_chunk("fuel-type-data", [fixture_page("fuel_type_data_p1")])
    swap = parse_chunk("interchange-data", [fixture_page("interchange_data_p1")])
    assert {row.facets[0] for row in fuel.silver} == {"CISO", "ERCO"}
    assert {row.facets[0] for row in swap.silver} == {"CISO", "ERCO"}
    assert all(not row.is_forecast for row in (*fuel.silver, *swap.silver))


# --- period_start_utc -------------------------------------------------------------------


@pytest.mark.parametrize(
    ("label", "expected"),
    [
        ("2025-01-15T19", datetime(2025, 1, 15, 18, tzinfo=UTC)),
        ("2025-01-15T00", datetime(2025, 1, 14, 23, tzinfo=UTC)),
        ("2025-01-01T00", datetime(2024, 12, 31, 23, tzinfo=UTC)),
        ("2024-03-01T00", datetime(2024, 2, 29, 23, tzinfo=UTC)),
    ],
)
def test_the_shift_crosses_midnight_and_year_and_month_boundaries(
    label: str, expected: datetime
) -> None:
    assert period_start_utc(label) == expected
    assert period_start_utc(label).tzinfo is UTC


def test_the_first_hour_of_year_one_is_an_invalid_record_not_a_crash() -> None:
    result = parse_chunk("region-data", [page([region(period="0001-01-01T00")])])
    assert result.silver == ()
    assert [(q.reason, q.detail) for q in result.quarantine] == [
        ("invalid_record", "period:out_of_range")
    ]


# --- nulls ------------------------------------------------------------------------------


def test_a_null_value_and_null_units_are_valid_and_stay_null() -> None:
    rows = [region(value=None), region(period="2025-01-15T20", value="5", units=None)]
    result = parse_chunk("region-data", [page(rows)])
    assert result.quarantine == ()
    assert [(r.value, r.units) for r in result.silver] == [(None, UNITS), (5.0, None)]
    assert result.silver[0].value_hash == value_hash(None, UNITS)
    assert result.silver[0].value_hash != value_hash(0.0, UNITS)


# --- invalid records (AC-12) ------------------------------------------------------------

REJECTED = "REJECTED-INPUT-7731"


def test_an_invalid_record_is_quarantined_and_the_valid_ones_are_kept() -> None:
    bad = region(period="2025-01-15T20", value="not-a-number")
    result = parse_chunk("region-data", [page([region(), bad, region(period="2025-01-15T21")])])
    assert result.rows_read == 3
    assert len(result.silver) == 2
    (quarantined,) = result.quarantine
    assert quarantined.reason == "invalid_record"
    assert quarantined.detail == "value:value_error"
    assert quarantined.route == "region-data"
    assert quarantined.record_hash == record_hash(bad)
    assert json.loads(quarantined.record) == bad


def test_several_failures_are_listed_sorted_by_field_and_type_including_a_missing_key() -> None:
    bad = region(period="2025-13-40T99", value="x")
    del bad["value-units"]
    bad["type"] = "TI"
    result = parse_chunk("region-data", [page([bad])])
    (quarantined,) = result.quarantine
    assert quarantined.detail == (
        "period:value_error,type:literal_error,value-units:missing,value:value_error"
    )


@pytest.mark.parametrize("field", ["period", "value", "type", "respondent"])
def test_the_rejected_input_appears_in_no_error_or_detail_field(field: str) -> None:
    bad = region()
    bad[field] = REJECTED
    result = parse_chunk("region-data", [page([bad])])
    (quarantined,) = result.quarantine
    assert quarantined.reason == "invalid_record"
    assert quarantined.detail is not None
    assert REJECTED not in quarantined.detail
    assert REJECTED not in repr(quarantined.detail) + quarantined.record_hash
    assert REJECTED not in quarantined.payload_hash


def test_a_bad_period_label_is_invalid() -> None:
    labels = ["2025-01-15", "2025-01-15T19:00", "2025-01-15 19", "2025-02-30T10", "2025-01-15T24"]
    result = parse_chunk("region-data", [page([region(period=text) for text in labels])])
    assert result.silver == ()
    assert [q.detail for q in result.quarantine] == ["period:value_error"] * len(labels)


def test_an_unconfigured_respondent_is_invalid() -> None:
    result = parse_chunk("region-data", [page([region(respondent="PJM")])])
    assert result.silver == ()
    assert result.quarantine[0].detail == "respondent:value_error"


def test_a_bad_envelope_fails_the_chunk_and_quarantines_nothing() -> None:
    with pytest.raises(EnvelopeError):
        parse_chunk("region-data", [page([region()]), Page(5000, b'{"error": "boom"}')])


def test_an_unknown_route_is_refused() -> None:
    with pytest.raises(ValueError, match="unknown route"):
        parse_chunk("nope", [])


# --- duplicates (AC-18) -----------------------------------------------------------------


def test_exact_duplicates_in_one_page_collapse_to_one_row() -> None:
    result = parse_chunk("region-data", [page([region(), region()])])
    assert result.rows_read == 2
    assert len(result.silver) == 1
    assert result.quarantine == ()


def test_exact_duplicates_that_differ_only_in_ignored_fields_collapse() -> None:
    renamed = region()
    renamed["respondent-name"] = "Another label"
    result = parse_chunk("region-data", [page([region(), renamed])])
    assert len(result.silver) == 1
    assert result.quarantine == ()


def test_exact_duplicates_across_pages_collapse() -> None:
    result = parse_chunk("region-data", [page([region()], 0), page([region()], 5000)])
    assert len(result.silver) == 1
    assert result.quarantine == ()


def test_conflicting_duplicates_in_one_page_are_all_quarantined_and_none_merged() -> None:
    other = region(period="2025-01-15T20")
    rows = [region(value="100"), other, region(value="101")]
    result = parse_chunk("region-data", [page(rows)])
    assert [r.period_start_utc.hour for r in result.silver] == [19]
    assert [q.reason for q in result.quarantine] == ["conflicting_duplicate"] * 2
    assert {json.loads(q.record)["value"] for q in result.quarantine} == {"100", "101"}
    assert all(q.detail is None for q in result.quarantine)
    assert len({q.record_hash for q in result.quarantine}) == 2


def test_conflicting_duplicates_across_pages_keep_their_own_page_origin() -> None:
    first, second = page([region(value="100")], 0), page([region(value="101")], 5000)
    result = parse_chunk("region-data", [first, second])
    assert result.silver == ()
    assert [(q.page_offset, json.loads(q.record)["value"]) for q in result.quarantine] == [
        (0, "100"),
        (5000, "101"),
    ]
    assert result.quarantine[0].payload_hash != result.quarantine[1].payload_hash


def test_a_value_against_a_null_and_a_units_change_both_conflict() -> None:
    by_null = parse_chunk("region-data", [page([region(value="1"), region(value=None)])])
    by_units = parse_chunk("region-data", [page([region(), region(units="other")])])
    assert len(by_null.quarantine) == len(by_units.quarantine) == 2
    assert by_null.silver == by_units.silver == ()


def test_three_copies_with_two_distinct_values_quarantine_two_records() -> None:
    result = parse_chunk("region-data", [page([region(), region(value="7"), region()])])
    assert len(result.quarantine) == 2
    assert result.silver == ()


def test_the_same_period_for_another_type_or_respondent_is_not_a_duplicate() -> None:
    rows = [region(), region(type_="NG", value="9"), region(respondent="ERCO", value="8")]
    result = parse_chunk("region-data", [page(rows)])
    assert len(result.silver) == 3
    assert result.quarantine == ()


def test_the_same_key_that_is_also_invalid_elsewhere_keeps_the_valid_copy() -> None:
    result = parse_chunk("region-data", [page([region(), region(value="bad")])])
    assert len(result.silver) == 1
    assert [q.reason for q in result.quarantine] == ["invalid_record"]


# --- stability --------------------------------------------------------------------------


def test_parsing_the_same_pages_twice_gives_equal_results() -> None:
    rows = [region(), region(value="1"), region(period="2025-01-15T20"), region(value="bad")]
    pages = [page(rows)]
    first: ParsedChunk = parse_chunk("region-data", pages)
    assert parse_chunk("region-data", pages) == first
