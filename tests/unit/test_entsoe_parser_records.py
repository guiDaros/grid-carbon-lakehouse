"""ENTSO-E parser, records (specs/003, T5b): headers, values, duplicates, quarantine, the share.

Sanitized fixtures plus hand-written XML only.
"""

import json
from datetime import UTC, datetime

import pytest
from entsoe_parser_support import (
    DE_LU,
    END_EIGHT,
    GENERATION,
    LOAD,
    PRICE,
    ZONE_BY_NAME,
    document,
    generation_series,
    load_series,
    period,
    point,
    price_series,
    recorded,
)

from gridcarbon.hashing import value_hash
from gridcarbon.quarantine import QuarantineShareError, check_quarantine_share
from gridcarbon.sources.entsoe.parser import ParsedChunk, parse_chunk

T0 = datetime(2026, 12, 15, tzinfo=UTC)


def parse_load(*series: str) -> ParsedChunk:
    return parse_chunk(LOAD, DE_LU, document(*series))


def parse_generation(*series: str) -> ParsedChunk:
    return parse_chunk(GENERATION, DE_LU, document(*series))


def parse_price(*series: str) -> ParsedChunk:
    return parse_chunk(PRICE, DE_LU, document(*series, root="Publication_MarketDocument"))


def price_points(*values: str | None) -> list[str]:
    return [point(i, v, "price.amount") for i, v in enumerate(values, start=1)]


def quantities(*values: str | None) -> list[str]:
    return [point(i, v) for i, v in enumerate(values, start=1)]


# --- silver columns per dataset (D-33) ----------------------------------------------------


def test_load_rows_carry_the_zone_the_unit_and_no_other_key_column() -> None:
    row = parse_load(load_series([period(points=quantities("1.5"))])).silver[0]

    assert (row.zone, row.psr_type, row.direction, row.sequence) == ("DE-LU", "", "", "")
    assert (row.units, row.resolution, row.period_start_utc) == ("MAW", "PT15M", T0)
    assert row.value_hash == value_hash(1.5, "MAW")


def test_the_same_production_type_in_both_directions_gives_two_keys() -> None:
    body = quantities("1.5")
    rows = parse_generation(
        generation_series([period(points=body)], psr="B10", direction="in"),
        generation_series([period(points=body)], psr="B10", direction="out"),
    )

    assert {(r.psr_type, r.direction) for r in rows.silver} == {
        ("B10", "generation"),
        ("B10", "consumption"),
    }
    assert rows.quarantine == ()


@pytest.mark.parametrize("case", ["generation_by_type_de_lu", "generation_by_type_es"])
def test_recorded_storage_types_appear_in_both_directions_without_a_conflict(case: str) -> None:
    rec = recorded(case)

    parsed = parse_chunk(rec.dataset, rec.zone, rec.body)

    pairs = {(r.psr_type, r.direction) for r in parsed.silver}
    assert ("B10", "generation") in pairs
    assert ("B10", "consumption") in pairs
    assert {direction for _, direction in pairs} == {"generation", "consumption"}
    assert parsed.quarantine == ()


@pytest.mark.parametrize(
    ("case", "sequences"),
    [
        ("day_ahead_price_de_lu", {"1", "2"}),
        ("day_ahead_price_fr", {""}),
        ("day_ahead_price_es", {""}),
    ],
)
def test_recorded_day_ahead_sequences(case: str, sequences: set[str]) -> None:
    rec = recorded(case)

    rows = parse_chunk(rec.dataset, rec.zone, rec.body).silver

    assert {r.sequence for r in rows} == sequences
    assert {r.units for r in rows} == {"EUR/MWH"}
    assert {r.psr_type for r in rows} == {""}


def test_two_sequences_of_one_interval_are_two_rows_not_a_conflict() -> None:
    parsed = parse_price(
        price_series([period(points=price_points("1.5"))], sequence="1"),
        price_series([period(points=price_points("9.5"))], sequence="2"),
    )

    assert sorted((r.sequence, r.value) for r in parsed.silver[::4]) == [("1", 1.5), ("2", 9.5)]
    assert parsed.quarantine == ()


def test_a_negative_and_a_zero_price_are_valid() -> None:
    parsed = parse_price(price_series([period(points=price_points("-12.5", "0", "0.00", "-0"))]))

    assert [r.value for r in parsed.silver] == [-12.5, 0.0, 0.0, 0.0]
    assert parsed.quarantine == ()


# --- invalid values ------------------------------------------------------------------------


@pytest.mark.parametrize(
    "bad", [None, "", "nan", "inf", "-inf", "abc", "1,5", "1e999", "1 2", "0x10", "--1"]
)
def test_a_missing_or_non_finite_value_is_quarantined_and_leaves_no_rows(bad: str | None) -> None:
    body = quantities("1.5", bad, "3.5", "4.5")

    parsed = parse_load(load_series([period(points=body)]))

    assert parsed.rows_read == 4
    assert [r.value for r in parsed.silver] == [1.5, 3.5, 4.5]
    assert len(parsed.quarantine) == 1
    record = parsed.quarantine[0]
    assert (record.route, record.reason, record.page_offset) == ("actual_load", "invalid_record", 0)
    assert record.detail is not None
    assert "value" in record.detail


def test_an_invalid_point_does_not_extend_the_value_before_it() -> None:
    # Position 2 is invalid and covers 2..3 (position 4 starts the next block).
    body = [point(1, "1.5"), point(2, "x"), point(4, "4.5")]

    rows = parse_load(load_series([period(points=body)])).silver

    assert [(r.period_start_utc.minute, r.value) for r in rows] == [(0, 1.5), (45, 4.5)]


def test_quarantine_detail_names_fields_and_error_types_never_the_value() -> None:
    marker = "LEAK-MARKER"

    parsed = parse_load(load_series([period(points=quantities(marker, "1.5", "2.5", "3.5"))]))

    assert marker not in (parsed.quarantine[0].detail or "")
    assert parsed.quarantine[0].detail == "value:value_error"


# --- invalid headers (D-21) ----------------------------------------------------------------


@pytest.mark.parametrize(
    "series",
    [
        pytest.param(
            load_series([period(points=quantities("1", "2", "3", "4"))], unit=None), id="no-unit"
        ),
        pytest.param(
            load_series([period(points=quantities("1", "2", "3", "4"))], eic="10Y-OTHER-ZONE-"),
            id="other-zone",
        ),
    ],
)
def test_an_invalid_load_header_quarantines_all_its_points(series: str) -> None:
    good = load_series([period(points=quantities("1", "2", "3", "4"))], eic=DE_LU.eic)

    parsed = parse_load(series, good)

    assert parsed.rows_read == 8
    assert len(parsed.quarantine) == 4
    assert {q.reason for q in parsed.quarantine} == {"invalid_record"}
    assert len(parsed.silver) == 4


@pytest.mark.parametrize(
    ("kwargs", "detail"),
    [
        ({"direction": "both"}, "value_error"),
        ({"direction": None}, "value_error"),
        ({"psr": None}, "psr_type_code:string_type"),
        ({"psr": ""}, "psr_type_code:string_too_short"),
        ({"unit": None}, "quantity_unit:string_type"),
        ({"eic": "10Y-OTHER-ZONE-"}, "in_domain:value_error"),
    ],
)
def test_an_invalid_generation_header_quarantines_every_point_of_its_series(
    kwargs: dict[str, str | None], detail: str
) -> None:
    series = generation_series([period(points=quantities("1", "2", "3", "4"))], **kwargs)  # type: ignore[arg-type]

    parsed = parse_generation(series)

    assert (parsed.rows_read, len(parsed.quarantine), parsed.silver) == (4, 4, ())
    assert parsed.quarantine[0].detail is not None
    assert detail in parsed.quarantine[0].detail


def test_an_invalid_price_header_quarantines_every_point_of_its_series() -> None:
    bad = price_series([period(points=price_points("1", "2", "3", "4"))], currency=None)
    good = price_series([period(points=price_points("1", "2", "3", "4"))], sequence="1")

    parsed = parse_price(bad, good)

    assert (parsed.rows_read, len(parsed.quarantine), len(parsed.silver)) == (8, 4, 4)
    assert parsed.quarantine[0].detail == "currency:string_type"


# --- duplicates ----------------------------------------------------------------------------


def test_exact_duplicates_collapse_to_one_row_and_are_not_quarantined() -> None:
    series = load_series([period(points=quantities("1.5", "2.5", "3.5", "4.5"))])

    parsed = parse_load(series, series)

    assert (parsed.rows_read, len(parsed.silver), parsed.quarantine) == (8, 4, ())


def test_conflicting_duplicates_are_withheld_and_each_point_behind_them_is_quarantined_once() -> (
    None
):
    first = load_series([period(end=END_EIGHT, points=[point(1, "1.5")])])  # 1..8 = 1.5
    second = load_series([period(end=END_EIGHT, points=[point(1, "1.5"), point(5, "9.5")])])

    parsed = parse_load(first, second)

    # Intervals 5..8 conflict (1.5 against 9.5); 1..4 agree and stay.
    assert [r.period_start_utc.hour * 60 + r.period_start_utc.minute for r in parsed.silver] == [
        0,
        15,
        30,
        45,
    ]
    assert parsed.rows_read == 3
    assert [q.reason for q in parsed.quarantine] == ["conflicting_duplicate"] * 2
    records = [json.loads(q.record) for q in parsed.quarantine]
    assert [(r["position"], r["value"]) for r in records] == [(1, "1.5"), (5, "9.5")]


def test_a_conflict_between_units_is_also_withheld() -> None:
    body = quantities("1.5", "2.5", "3.5", "4.5")
    parsed = parse_load(
        load_series([period(points=body)], unit="MAW"),
        load_series([period(points=body)], unit="KWT"),
    )

    assert parsed.silver == ()
    assert len(parsed.quarantine) == 8


def test_three_copies_with_one_odd_one_out_quarantine_all_three_points() -> None:
    same = load_series([period(points=quantities("1.5", "2.5", "3.5", "4.5"))])
    odd = load_series([period(points=quantities("1.5", "2.5", "3.5", "9.5"))])

    parsed = parse_load(same, same, odd)

    assert [r.value for r in parsed.silver] == [1.5, 2.5, 3.5]
    assert len(parsed.quarantine) == 3  # the last position of each copy


# --- quarantine records --------------------------------------------------------------------


def test_equal_quantities_in_different_series_get_different_records() -> None:
    body = [point(1, "x"), *quantities(None, "2.5", "3.5")[1:]]
    first = generation_series([period(points=body)], psr="B01")
    second = generation_series([period(points=body)], psr="B04")

    parsed = parse_generation(first, second)

    hashes = {q.record_hash for q in parsed.quarantine}
    assert len(parsed.quarantine) == 2
    assert len(hashes) == 2


def test_a_quarantine_record_holds_the_header_the_period_start_and_the_position() -> None:
    parsed = parse_price(
        price_series([period(points=price_points("x", "2", "3", "4"))], sequence="2")
    )

    record = json.loads(parsed.quarantine[0].record)

    assert record["dataset"] == "day_ahead_price"
    assert record["zone"] == "DE-LU"
    assert record["sequence_position"] == "2"
    assert (record["period_start"], record["resolution"], record["position"]) == (
        "2026-12-15T00:00Z",
        "PT15M",
        1,
    )
    assert parsed.quarantine[0].payload_hash != ""


def test_the_record_is_canonical_json() -> None:
    parsed = parse_load(load_series([period(points=quantities("x", "2", "3", "4"))]))

    text = parsed.quarantine[0].record

    assert text == json.dumps(json.loads(text), sort_keys=True, separators=(",", ":"))


# --- the quarantine share counts published points (D-21, AC-36) ----------------------------


def share_series(bad_positions: set[int]) -> str:
    """Twenty published points over 100 intervals; the last one covers positions 20 to 100."""
    body = [point(i, "x" if i in bad_positions else "1.5") for i in range(1, 21)]
    return load_series([period(end="2026-12-16T01:00Z", points=body)])


def test_the_share_is_computed_on_published_points_not_intervals() -> None:
    at_limit = parse_load(share_series({20}))

    # One of 20 published points is exactly 5%. Counted on intervals it would be 81 of 100.
    assert (at_limit.rows_read, len(at_limit.quarantine), len(at_limit.silver)) == (20, 1, 19)
    check_quarantine_share("actual_load/DE-LU", at_limit.rows_read, len(at_limit.quarantine))

    over = parse_load(share_series({19, 20}))
    # 2 of 20 published points is 10%, though the two invalid points span 82 of 100 intervals.
    assert len(over.silver) == 18
    with pytest.raises(QuarantineShareError, match="actual_load/DE-LU"):
        check_quarantine_share("actual_load/DE-LU", over.rows_read, len(over.quarantine))


def test_an_invalid_header_adds_all_its_points_to_the_share() -> None:
    good = load_series([period(points=quantities("1", "2", "3", "4"))])
    bad = load_series([period(points=quantities("1", "2", "3", "4"))], unit=None)

    parsed = parse_load(good, bad)

    with pytest.raises(QuarantineShareError):
        check_quarantine_share("actual_load/DE-LU", parsed.rows_read, len(parsed.quarantine))


# --- misc ----------------------------------------------------------------------------------


def test_the_zone_of_the_request_decides_the_expected_domain() -> None:
    fr = ZONE_BY_NAME["FR"]
    series = load_series([period(points=quantities("1", "2", "3", "4"))], eic=fr.eic)

    parsed = parse_chunk(LOAD, fr, document(series))

    assert len(parsed.silver) == 4
    assert parsed.silver[0].zone == "FR"


def test_an_unknown_dataset_is_refused() -> None:
    from dataclasses import replace

    with pytest.raises(ValueError, match="unknown dataset"):
        parse_chunk(replace(LOAD, name="other"), DE_LU, document())
