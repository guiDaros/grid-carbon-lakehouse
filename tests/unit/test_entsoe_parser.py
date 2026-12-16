"""ENTSO-E parser, structure (specs/003, T5a): `Period` checks, `A01` / `A03`, interval times.

Sanitized fixtures plus hand-written XML only; CI has no raw folder. The point counts per case
are those of the recorder report (`docs/sources.md`, "ENTSO-E recorder run").
"""

import itertools
from datetime import UTC, datetime, timedelta

import pytest
from entsoe_parser_support import (
    DE_LU,
    END_EIGHT,
    END_FOUR,
    GENERATION,
    LOAD,
    PRICE,
    START,
    data_cases,
    document,
    load_series,
    period,
    point,
    price_series,
    recorded,
)

from gridcarbon.sources.entsoe.config import DATASETS
from gridcarbon.sources.entsoe.documents import DocumentError, Kind, classify
from gridcarbon.sources.entsoe.parser import ParsedChunk, ParseError, parse_chunk

T0 = datetime(2026, 12, 15, tzinfo=UTC)
QUARTER = timedelta(minutes=15)

# case -> (published points, intervals), from the recorder report and the Period lengths.
EXPECTED = {
    "actual_load_de_lu": (96, 96),
    "actual_load_fr": (96, 96),
    "actual_load_es": (95, 96),
    "day_ahead_price_de_lu": (382, 384),
    "day_ahead_price_de_lu_with_tomorrow": (382, 384),
    "day_ahead_price_fr": (191, 192),
    "day_ahead_price_es": (175, 192),
    "dst_actual_load_de_lu": (100, 100),
    "dst_day_ahead_price_de_lu": (149, 200),
    "dst_generation_by_type_de_lu": (1382, 1700),
    "generation_by_type_de_lu": (1409, 1632),
    "generation_by_type_fr": (1378, 1440),
    "generation_by_type_es": (779, 2208),
    "mtu_change_candidate_day_ahead_price_de_lu": (497, 504),
}


def parse_load(*series: str) -> ParsedChunk:
    return parse_chunk(LOAD, DE_LU, document(*series))


def full(count: int = 4) -> list[str]:
    return [point(position, f"{position}.5") for position in range(1, count + 1)]


# --- fixtures ------------------------------------------------------------------------------


def test_every_recorded_data_case_has_an_expectation() -> None:
    assert sorted(EXPECTED) == data_cases()


@pytest.mark.parametrize("case", sorted(EXPECTED))
def test_every_sanitized_fixture_parses_with_the_reported_counts(case: str) -> None:
    rec = recorded(case)

    parsed = parse_chunk(rec.dataset, rec.zone, rec.body)

    assert (parsed.rows_read, len(parsed.silver)) == EXPECTED[case]
    assert parsed.quarantine == ()


@pytest.mark.parametrize("case", sorted(EXPECTED))
def test_parsing_is_deterministic_and_rows_are_distinct_utc_intervals(case: str) -> None:
    rec = recorded(case)

    first = parse_chunk(rec.dataset, rec.zone, rec.body)

    assert first == parse_chunk(rec.dataset, rec.zone, rec.body)
    keys = [
        (r.psr_type, r.direction, r.sequence, r.period_start_utc, r.resolution)
        for r in first.silver
    ]
    assert len(set(keys)) == len(keys)
    assert all(r.period_start_utc.utcoffset() == timedelta(0) for r in first.silver)
    assert all(r.zone == rec.zone.name for r in first.silver)


def test_the_clock_change_day_is_all_utc_with_one_hundred_quarter_hours() -> None:
    rec = recorded("dst_actual_load_de_lu")

    starts = [r.period_start_utc for r in parse_chunk(rec.dataset, rec.zone, rec.body).silver]

    assert starts[0] == datetime(2026, 10, 24, 22, tzinfo=UTC)
    assert starts[-1] == datetime(2026, 10, 25, 22, 45, tzinfo=UTC)
    assert [b - a for a, b in itertools.pairwise(starts)] == [QUARTER] * 99


def test_day_ahead_intervals_reach_outside_the_requested_period() -> None:
    rec = recorded("day_ahead_price_de_lu")
    starts = [r.period_start_utc for r in parse_chunk(rec.dataset, rec.zone, rec.body).silver]

    assert rec.params["periodStart"] == "202612150000"
    assert min(starts) == datetime(2026, 12, 14, 23, tzinfo=UTC)  # before periodStart
    assert max(starts) == datetime(2026, 12, 16, 22, 45, tzinfo=UTC)  # after periodEnd


def test_day_ahead_future_hours_are_parsed() -> None:
    rec = recorded("day_ahead_price_de_lu_with_tomorrow")

    starts = [r.period_start_utc for r in parse_chunk(rec.dataset, rec.zone, rec.body).silver]

    assert max(starts) == datetime(2026, 12, 17, 22, 45, tzinfo=UTC)


def test_mixed_resolutions_keep_their_own_resolution_and_are_not_aggregated() -> None:
    rec = recorded("mtu_change_candidate_day_ahead_price_de_lu")

    rows = parse_chunk(rec.dataset, rec.zone, rec.body).silver

    hourly = [r for r in rows if r.resolution == "PT60M"]
    assert len(hourly) == 24
    assert {r.resolution for r in rows} == {"PT15M", "PT60M"}
    assert hourly[1].period_start_utc - hourly[0].period_start_utc == timedelta(hours=1)
    assert len(rows) == 24 + 192 + 288  # every row of every series, none merged


def test_one_start_in_two_resolutions_gives_two_rows() -> None:
    hourly = period(end="2026-12-15T02:00Z", resolution="PT60M", points=full(2))
    quarter = period(end=END_EIGHT, points=full(8))

    rows = parse_load(load_series([hourly]), load_series([quarter])).silver

    at_start = [r for r in rows if r.period_start_utc == T0]
    assert sorted(r.resolution for r in at_start) == ["PT15M", "PT60M"]
    assert len(rows) == 2 + 8


def test_acknowledgements_never_reach_the_parser_as_data() -> None:
    for case in ("no_data_actual_load_de_lu_2017", "bad_request_actual_load_invalid_domain"):
        rec = recorded(case)
        assert classify(rec.body).kind is Kind.NO_DATA

        with pytest.raises(ParseError, match="unexpected root"):
            parse_chunk(rec.dataset, rec.zone, rec.body)


def test_a_document_of_the_wrong_kind_fails_the_chunk() -> None:
    rec = recorded("actual_load_de_lu")

    with pytest.raises(ParseError, match="unexpected root"):
        parse_chunk(PRICE, rec.zone, rec.body)


@pytest.mark.parametrize(
    "body",
    [
        b"\xff\xfe<x/>",
        b'<!DOCTYPE d [<!ENTITY e "x">]><GL_MarketDocument>&e;</GL_MarketDocument>',
        b"<GL_MarketDocument><TimeSeries>",
        b"",
    ],
    ids=["not-utf-8", "doctype", "cut-off", "empty"],
)
def test_refused_bodies_raise_a_document_error(body: bytes) -> None:
    with pytest.raises(DocumentError):
        parse_chunk(LOAD, DE_LU, body)


def test_every_configured_dataset_has_a_parser_spec() -> None:
    for dataset in DATASETS:
        rec = recorded(
            {"A65": "actual_load_de_lu", "A75": "generation_by_type_de_lu"}.get(
                dataset.document_type, "day_ahead_price_de_lu"
            )
        )
        assert parse_chunk(rec.dataset, rec.zone, rec.body).rows_read > 0


# --- A01 -----------------------------------------------------------------------------------


def test_a01_with_one_point_per_position_gives_one_row_each() -> None:
    parsed = parse_load(load_series([period(points=full())], curve="A01"))

    assert [r.period_start_utc for r in parsed.silver] == [T0 + i * QUARTER for i in range(4)]
    assert [r.value for r in parsed.silver] == [1.5, 2.5, 3.5, 4.5]
    assert parsed.rows_read == 4


@pytest.mark.parametrize(
    "points",
    [
        pytest.param(full(3), id="fewer-points"),
        pytest.param([*full(4), point(5)], id="more-points"),
        pytest.param([*full(3), point(3)], id="repeated-position"),
        pytest.param([point(p) for p in (2, 3, 4, 5)], id="shifted-positions"),
        pytest.param([], id="no-points"),
    ],
)
def test_a01_with_a_wrong_point_set_fails_the_chunk(points: list[str]) -> None:
    with pytest.raises(ParseError):
        parse_load(load_series([period(points=points)], curve="A01"))


# --- A03 -----------------------------------------------------------------------------------


def test_a03_forward_fills_to_the_declared_end_and_never_beyond() -> None:
    body = [point(1, "1.5"), point(3, "3.5")]

    rows = parse_load(load_series([period(end=END_EIGHT, points=body)])).silver

    assert [r.value for r in rows] == [1.5, 1.5, 3.5, 3.5, 3.5, 3.5, 3.5, 3.5]
    assert rows[-1].period_start_utc == datetime(2026, 12, 15, 1, 45, tzinfo=UTC)
    assert all(r.period_start_utc < datetime(2026, 12, 15, 2, tzinfo=UTC) for r in rows)


def test_a03_counts_published_points_not_expanded_intervals() -> None:
    parsed = parse_load(load_series([period(end=END_EIGHT, points=[point(1), point(5)])]))

    assert (parsed.rows_read, len(parsed.silver)) == (2, 8)


def test_a03_accepts_points_in_any_order() -> None:
    rows = parse_load(load_series([period(points=[point(3, "3.5"), point(1, "1.5")])])).silver

    assert [r.value for r in rows] == [1.5, 1.5, 3.5, 3.5]


def test_a03_fill_stops_at_the_end_of_each_period() -> None:
    first = period(start=START, end="2026-12-15T00:30Z", points=[point(1, "1.5")])
    second = period(start="2026-12-15T00:30Z", end=END_FOUR, points=[point(2, "2.5")])

    # The second Period has no position 1: it fails, so the first one's value is never carried in.
    with pytest.raises(ParseError, match="no position 1"):
        parse_load(load_series([first, second]))

    second = period(start="2026-12-15T00:30Z", end=END_FOUR, points=[point(1, "9.5")])
    rows = parse_load(load_series([first, second])).silver
    assert [r.value for r in rows] == [1.5, 1.5, 9.5, 9.5]


@pytest.mark.parametrize(
    ("points", "message"),
    [
        pytest.param([point(2)], "no position 1", id="no-position-1"),
        pytest.param([], "no position 1", id="no-points"),
        pytest.param([point(1), point(5)], "outside", id="beyond-the-end"),
        pytest.param([point(1), point(1)], "repeats", id="repeated-position"),
    ],
)
def test_a03_violations_fail_the_chunk(points: list[str], message: str) -> None:
    with pytest.raises(ParseError, match=message):
        parse_load(load_series([period(points=points)]))


# --- Period header (D-25) and positions ----------------------------------------------------


@pytest.mark.parametrize(
    "bad",
    [
        pytest.param(period(interval=False, points=full()), id="no-timeInterval"),
        pytest.param(period(end=None, points=full()), id="no-end"),
        pytest.param(period(start="15/12/2026", points=full()), id="start-shape"),
        pytest.param(period(start="2026-13-15T00:00Z", points=full()), id="start-not-a-date"),
        pytest.param(period(start="2026-12-15T00:00:00Z", points=full()), id="seconds"),
        pytest.param(period(end=START, points=full()), id="empty-interval"),
        pytest.param(period(end="2026-12-14T23:00Z", points=full()), id="end-before-start"),
        pytest.param(period(resolution=None, points=full()), id="no-resolution"),
        pytest.param(period(resolution="PT5M", points=full()), id="unknown-resolution"),
        pytest.param(period(resolution="P1D", points=full()), id="daily-resolution"),
        pytest.param(period(end="2026-12-15T00:50Z", points=full(3)), id="not-a-whole-number"),
        pytest.param(period(end="2028-01-15T00:00Z", points=[point(1)]), id="too-long"),
    ],
)
def test_an_unusable_period_header_fails_the_chunk(bad: str) -> None:
    with pytest.raises(ParseError):
        parse_load(load_series([bad]))


@pytest.mark.parametrize("position", [None, "", "x", "1.0", "+1", "-1", "0x1"])
def test_a_position_that_is_missing_or_not_an_integer_fails_the_chunk(
    position: str | None,
) -> None:
    with pytest.raises(ParseError, match="position"):
        parse_load(load_series([period(points=[point(position), *full(4)[1:]])]))


def test_position_zero_is_outside_the_period() -> None:
    with pytest.raises(ParseError):
        parse_load(load_series([period(points=[point(0), *full(4)])]))


@pytest.mark.parametrize("curve", [None, "", "A02", "A04", "a03"])
def test_an_unsupported_curve_type_fails_the_chunk(curve: str | None) -> None:
    with pytest.raises(ParseError, match="curve"):
        parse_load(load_series([period(points=full())], curve=curve))


def test_a_period_in_a_later_series_still_fails_the_whole_chunk() -> None:
    good = load_series([period(points=full())])
    bad = load_series([period(points=full(2))], curve="A01")

    with pytest.raises(ParseError):
        parse_load(good, bad)


def test_error_messages_hold_no_body_content() -> None:
    marker = "SECRET-MARKER"
    bad = period(start=marker, points=full())

    with pytest.raises(ParseError) as caught:
        parse_load(load_series([bad]))

    assert marker not in str(caught.value)


def test_a_price_document_reads_price_amount() -> None:
    body = document(
        price_series([period(points=[point(1, "-3.25", "price.amount")])]),
        root="Publication_MarketDocument",
    )

    rows = parse_chunk(PRICE, DE_LU, body).silver

    assert [r.value for r in rows] == [-3.25] * 4


def test_generation_is_not_a_load_document() -> None:
    rec = recorded("generation_by_type_de_lu")

    assert parse_chunk(GENERATION, rec.zone, rec.body).rows_read == 1409
