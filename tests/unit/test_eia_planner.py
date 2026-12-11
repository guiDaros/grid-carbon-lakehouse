"""EIA window planner and coverage-advance rule (specs/002-eia-ingestion, T2)."""

from datetime import UTC, datetime, timedelta, timezone
from itertools import pairwise

import pytest

from gridcarbon.coverage import (
    HOUR,
    AdvanceOutcome,
    FutureEndError,
    GapTooLargeError,
    MisalignedBoundError,
    MissingCoverageError,
    Mode,
    NaiveDatetimeError,
    advance,
    floor_hour,
)
from gridcarbon.sources.eia.config import (
    CHUNK_SIZE,
    FORECAST_HORIZON,
    INTERCHANGE_DATA,
    MAX_GAP,
    REGION_DATA,
    REPROCESSING_WINDOW,
    RESPONDENTS,
    ROUTES,
)
from gridcarbon.sources.eia.planner import (
    REGION_FORECAST,
    STREAMS,
    Plan,
    chunk,
    plan,
    request_labels,
)
from gridcarbon.windows import TimeWindow

# The current hour of every test, and a `now` inside it.
HOUR_NOW = datetime(2026, 12, 6, 12, tzinfo=UTC)
NOW = HOUR_NOW + timedelta(minutes=34, seconds=56, microseconds=789)


def coverage_at(
    covered_through: datetime, **overrides: datetime
) -> dict[tuple[str, str], datetime]:
    """Every configured (route, respondent) at `covered_through`.

    `overrides` keys are `<route>__<respondent>` with `-` in the route written as `_`.
    """
    coverage = {
        (route, respondent): covered_through for route in ROUTES for respondent in RESPONDENTS
    }
    for key, value in overrides.items():
        route, respondent = key.split("__")
        coverage[(route.replace("_", "-"), respondent)] = value
    return coverage


def realised(result: Plan) -> list[TimeWindow]:
    return [sp.window for sp in result.streams if not sp.stream.forecast]


def forecast(result: Plan) -> TimeWindow:
    (window,) = [sp.window for sp in result.streams if sp.stream.forecast]
    return window


# --- Regular run: end (D-29) ----------------------------------------------------------------


@pytest.mark.parametrize(
    "now",
    [
        HOUR_NOW,
        HOUR_NOW + timedelta(microseconds=1),
        NOW,
        HOUR_NOW + HOUR - timedelta(microseconds=1),
        # Same instants with offsets, including a non-whole-hour one.
        datetime(2026, 12, 6, 13, 34, tzinfo=timezone(timedelta(hours=1))),
        datetime(2026, 12, 6, 18, 0, tzinfo=timezone(timedelta(hours=5, minutes=30))),
    ],
)
def test_regular_end_is_now_floored_to_the_utc_hour(now: datetime) -> None:
    result = plan(None, now, coverage_at(HOUR_NOW - HOUR))

    assert result.mode is Mode.REGULAR
    assert result.requested is None
    assert result.effective.end == HOUR_NOW
    assert result.effective.end.tzinfo is UTC


def test_floor_hour_converts_to_utc_before_truncating() -> None:
    # 18:00 at +05:30 is 12:30 UTC; truncating before converting would give 12:30.
    instant = datetime(2026, 12, 6, 18, 0, tzinfo=timezone(timedelta(hours=5, minutes=30)))

    assert floor_hour(instant) == HOUR_NOW


# --- Regular run: start (D-29, D-37, D-38; AC-13) -------------------------------------------


@pytest.mark.parametrize(
    ("hours_behind", "expected_start"),
    [
        # `hours_behind` is end - (covered_through + 1h), the hours not yet covered.
        pytest.param(0, HOUR_NOW - REPROCESSING_WINDOW, id="fully-covered-repulls-72h"),
        pytest.param(10, HOUR_NOW - REPROCESSING_WINDOW, id="less-than-72h-behind-repulls-72h"),
        pytest.param(72, HOUR_NOW - REPROCESSING_WINDOW, id="exactly-72h-behind-repulls-72h"),
        pytest.param(73, HOUR_NOW - timedelta(hours=73), id="73h-behind-starts-after-coverage"),
        pytest.param(100, HOUR_NOW - timedelta(hours=100), id="100h-behind-starts-after-coverage"),
    ],
)
def test_regular_start_is_coverage_plus_1h_capped_at_end_minus_72h(
    hours_behind: int, expected_start: datetime
) -> None:
    covered_through = HOUR_NOW - timedelta(hours=hours_behind) - HOUR

    result = plan(None, NOW, coverage_at(covered_through))

    assert result.effective == TimeWindow(expected_start, HOUR_NOW)
    assert realised(result) == [result.effective] * 3


def test_regular_start_uses_the_minimum_coverage_over_routes_and_respondents() -> None:
    oldest = HOUR_NOW - timedelta(hours=120)
    coverage = coverage_at(
        HOUR_NOW - HOUR,
        region_data__CISO=HOUR_NOW - timedelta(hours=90),
        interchange_data__ERCO=oldest,
        fuel_type_data__CISO=HOUR_NOW - timedelta(hours=100),
    )

    result = plan(None, NOW, coverage)

    assert result.effective.start == oldest + HOUR


def test_regular_coverage_of_pairs_not_configured_is_ignored() -> None:
    coverage = coverage_at(HOUR_NOW - HOUR)
    coverage[(REGION_DATA, "PJM")] = HOUR_NOW - timedelta(days=30)

    result = plan(None, NOW, coverage)

    assert result.effective.start == HOUR_NOW - REPROCESSING_WINDOW


def test_regular_without_any_coverage_fails_and_asks_for_a_backfill() -> None:
    with pytest.raises(MissingCoverageError, match="run a backfill"):
        plan(None, NOW, {})


def test_regular_with_one_pair_missing_fails_and_names_that_pair() -> None:
    coverage = coverage_at(HOUR_NOW - HOUR)
    del coverage[(INTERCHANGE_DATA, "ERCO")]

    with pytest.raises(MissingCoverageError, match="interchange-data/ERCO") as excinfo:
        plan(None, NOW, coverage)

    assert "CISO" not in str(excinfo.value)


# --- Regular run: gap rule (D-29, D-37; AC-14) ----------------------------------------------


def test_regular_gap_of_exactly_7_days_is_accepted() -> None:
    covered_through = HOUR_NOW - MAX_GAP - HOUR

    result = plan(None, NOW, coverage_at(covered_through))

    assert result.effective == TimeWindow(HOUR_NOW - MAX_GAP, HOUR_NOW)


def test_regular_gap_of_7_days_plus_1h_fails_and_asks_for_a_backfill() -> None:
    covered_through = HOUR_NOW - MAX_GAP - 2 * HOUR

    with pytest.raises(GapTooLargeError, match="run a backfill"):
        plan(None, NOW, coverage_at(covered_through))


def test_regular_gap_is_measured_from_the_minimum_coverage() -> None:
    coverage = coverage_at(HOUR_NOW - HOUR, fuel_type_data__ERCO=HOUR_NOW - MAX_GAP - 2 * HOUR)

    with pytest.raises(GapTooLargeError):
        plan(None, NOW, coverage)


# --- Backfill (D-17, D-23, D-39; AC-2, AC-27) -----------------------------------------------


def test_backfill_effective_window_is_padded_72h_before_start() -> None:
    requested = TimeWindow(datetime(2026, 12, 1, tzinfo=UTC), datetime(2026, 12, 1, 3, tzinfo=UTC))

    result = plan(requested, NOW, {})

    assert result.mode is Mode.BACKFILL
    assert result.requested == requested
    assert result.effective == TimeWindow(requested.start - REPROCESSING_WINDOW, requested.end)
    assert realised(result) == [result.effective] * 3


def test_backfill_ignores_coverage_and_the_gap_rule() -> None:
    requested = TimeWindow(HOUR_NOW - timedelta(days=60), HOUR_NOW - timedelta(days=59))

    result = plan(requested, NOW, coverage_at(HOUR_NOW - timedelta(days=90)))

    assert result.effective.start == requested.start - REPROCESSING_WINDOW


def test_backfill_end_equal_to_the_current_hour_is_accepted() -> None:
    requested = TimeWindow(HOUR_NOW - timedelta(days=1), HOUR_NOW)

    result = plan(requested, NOW, {})

    assert result.effective.end == HOUR_NOW


def test_backfill_end_one_hour_after_the_current_hour_is_rejected() -> None:
    requested = TimeWindow(HOUR_NOW - timedelta(days=1), HOUR_NOW + HOUR)

    with pytest.raises(FutureEndError) as excinfo:
        plan(requested, NOW, {})

    message = str(excinfo.value)
    assert "--end" in message
    assert HOUR_NOW.isoformat() in message


@pytest.mark.parametrize(
    "requested",
    [
        pytest.param(
            TimeWindow(HOUR_NOW - timedelta(days=1, minutes=30), HOUR_NOW), id="start-minutes"
        ),
        pytest.param(
            TimeWindow(HOUR_NOW - timedelta(days=1), HOUR_NOW - timedelta(seconds=1)),
            id="end-seconds",
        ),
        pytest.param(
            TimeWindow(HOUR_NOW - timedelta(days=1), HOUR_NOW - timedelta(microseconds=1)),
            id="end-microseconds",
        ),
    ],
)
def test_backfill_bounds_not_on_an_exact_hour_are_rejected(requested: TimeWindow) -> None:
    with pytest.raises(MisalignedBoundError, match="exact UTC hour"):
        plan(requested, NOW, {})


def test_backfill_bounds_on_the_hour_in_a_half_hour_offset_are_rejected() -> None:
    # 10:00 at +05:30 is 04:30 UTC: on the hour locally, not in UTC.
    ist = timezone(timedelta(hours=5, minutes=30))
    requested = TimeWindow(datetime(2026, 12, 1, 10, tzinfo=ist), datetime(2026, 12, 2, tzinfo=UTC))

    with pytest.raises(MisalignedBoundError, match="--start"):
        plan(requested, NOW, {})


# --- Forecast stream (D-18; AC-15 partial) --------------------------------------------------


def test_regular_forecast_runs_from_effective_start_to_end_plus_72h() -> None:
    result = plan(None, NOW, coverage_at(HOUR_NOW - HOUR))

    assert forecast(result) == TimeWindow(result.effective.start, HOUR_NOW + FORECAST_HORIZON)
    assert all(window.end == HOUR_NOW for window in realised(result))


def test_backfill_forecast_has_no_horizon_and_stays_inside_the_window() -> None:
    requested = TimeWindow(HOUR_NOW - timedelta(days=2), HOUR_NOW)

    result = plan(requested, NOW, {})

    assert forecast(result) == result.effective


@pytest.mark.parametrize("requested", [None, TimeWindow(HOUR_NOW - timedelta(days=1), HOUR_NOW)])
def test_every_mode_plans_the_four_streams_in_run_order(requested: TimeWindow | None) -> None:
    result = plan(requested, NOW, coverage_at(HOUR_NOW - HOUR))

    assert tuple(sp.stream for sp in result.streams) == STREAMS
    assert STREAMS[1] == REGION_FORECAST


# --- Chunks (D-31) --------------------------------------------------------------------------

START = datetime(2026, 11, 1, tzinfo=UTC)


@pytest.mark.parametrize(
    ("length", "expected_sizes"),
    [
        pytest.param(HOUR, [HOUR], id="1h-one-chunk"),
        pytest.param(timedelta(hours=23), [timedelta(hours=23)], id="under-1-day-one-chunk"),
        pytest.param(CHUNK_SIZE, [CHUNK_SIZE], id="exactly-7-days-one-chunk"),
        pytest.param(CHUNK_SIZE + HOUR, [CHUNK_SIZE, HOUR], id="7-days-plus-1h-two-chunks"),
        pytest.param(
            2 * CHUNK_SIZE + timedelta(days=1),
            [CHUNK_SIZE, CHUNK_SIZE, timedelta(days=1)],
            id="15-days-three-chunks",
        ),
    ],
)
def test_chunks_are_contiguous_oldest_first_and_at_most_7_days(
    length: timedelta, expected_sizes: list[timedelta]
) -> None:
    window = TimeWindow(START, START + length)

    chunks = chunk(window)

    assert [c.end - c.start for c in chunks] == expected_sizes
    assert chunks[0].start == window.start
    assert chunks[-1].end == window.end
    assert all(a.end == b.start for a, b in pairwise(chunks))


def test_plan_chunks_each_stream_window() -> None:
    covered_through = HOUR_NOW - MAX_GAP - HOUR  # effective window of exactly 7 days

    result = plan(None, NOW, coverage_at(covered_through))

    for stream_plan in result.streams:
        assert stream_plan.chunks == chunk(stream_plan.window)
    # Realised: 7 days, one chunk. Forecast: 7 days + 72h, two chunks.
    assert [len(sp.chunks) for sp in result.streams] == [1, 2, 1, 1]


# --- Request labels (D-5, D-28; AC-2 partial) -----------------------------------------------


def test_request_labels_are_start_plus_1h_and_end_both_hour_ending() -> None:
    window = TimeWindow(datetime(2026, 12, 1, tzinfo=UTC), datetime(2026, 12, 1, 3, tzinfo=UTC))

    assert request_labels(window) == ("2026-12-01T01", "2026-12-01T03")


def test_request_labels_of_adjacent_chunks_share_no_label() -> None:
    first, second = chunk(TimeWindow(START, START + CHUNK_SIZE + timedelta(hours=5)))

    first_labels = request_labels(first)
    second_labels = request_labels(second)

    assert first_labels[1] == "2026-11-08T00"
    assert second_labels[0] == "2026-11-08T01"


def test_request_labels_cross_midnight_into_the_next_day() -> None:
    window = TimeWindow(datetime(2026, 12, 31, 23, tzinfo=UTC), datetime(2027, 1, 1, tzinfo=UTC))

    assert request_labels(window) == ("2027-01-01T00", "2027-01-01T00")


# --- Coverage advance (D-38; AC-26 partial) -------------------------------------------------

COVERED = datetime(2026, 12, 1, 10, tzinfo=UTC)


@pytest.mark.parametrize(
    ("window", "current", "outcome", "expected"),
    [
        pytest.param(
            TimeWindow(COVERED - timedelta(hours=5), COVERED + timedelta(hours=5)),
            None,
            AdvanceOutcome.ADVANCED,
            COVERED + timedelta(hours=4),
            id="no-watermark-chunk-sets-it",
        ),
        pytest.param(
            TimeWindow(COVERED + HOUR, COVERED + timedelta(hours=5)),
            COVERED,
            AdvanceOutcome.ADVANCED,
            COVERED + timedelta(hours=4),
            id="contiguous-chunk-advances",
        ),
        pytest.param(
            TimeWindow(COVERED - timedelta(hours=72), COVERED + timedelta(hours=3)),
            COVERED,
            AdvanceOutcome.ADVANCED,
            COVERED + timedelta(hours=2),
            id="overlapping-chunk-advances",
        ),
        pytest.param(
            TimeWindow(COVERED + 2 * HOUR, COVERED + timedelta(hours=5)),
            COVERED,
            AdvanceOutcome.DISJOINT,
            COVERED,
            id="chunk-starting-after-coverage-plus-1h-is-disjoint",
        ),
        pytest.param(
            TimeWindow(COVERED - timedelta(hours=10), COVERED - timedelta(hours=5)),
            COVERED,
            AdvanceOutcome.UNCHANGED,
            COVERED,
            id="older-chunk-never-regresses",
        ),
        pytest.param(
            TimeWindow(COVERED - timedelta(hours=10), COVERED + HOUR),
            COVERED,
            AdvanceOutcome.UNCHANGED,
            COVERED,
            id="chunk-ending-at-coverage-is-unchanged",
        ),
    ],
)
def test_advance_rule(
    window: TimeWindow,
    current: datetime | None,
    outcome: AdvanceOutcome,
    expected: datetime,
) -> None:
    result = advance(window, current)

    assert result.outcome is outcome
    assert result.covered_through == expected


def test_advance_over_the_chunks_of_one_plan_reaches_end_minus_1h() -> None:
    covered_through = HOUR_NOW - MAX_GAP - HOUR
    result = plan(None, NOW, coverage_at(covered_through))
    long_window = TimeWindow(result.effective.start, result.effective.end + CHUNK_SIZE)

    current: datetime | None = covered_through
    for c in chunk(long_window):
        step = advance(c, current)
        assert step.outcome is AdvanceOutcome.ADVANCED
        current = step.covered_through

    assert current == long_window.end - HOUR


# --- Input validation -----------------------------------------------------------------------

NAIVE = datetime(2026, 12, 6, 12)  # noqa: DTZ001 - naive on purpose: the planner must reject it


def test_naive_now_is_rejected() -> None:
    with pytest.raises(NaiveDatetimeError, match="now"):
        plan(None, NAIVE, coverage_at(HOUR_NOW - HOUR))


def test_naive_covered_through_is_rejected() -> None:
    coverage = coverage_at(HOUR_NOW - HOUR, region_data__ERCO=NAIVE - HOUR)

    with pytest.raises(NaiveDatetimeError, match="covered_through"):
        plan(None, NOW, coverage)


def test_naive_current_watermark_in_advance_is_rejected() -> None:
    with pytest.raises(NaiveDatetimeError, match="covered_through"):
        advance(TimeWindow(HOUR_NOW - HOUR, HOUR_NOW), NAIVE)


def test_covered_through_not_on_an_exact_hour_is_rejected() -> None:
    coverage = coverage_at(HOUR_NOW - HOUR, fuel_type_data__CISO=HOUR_NOW - timedelta(minutes=90))

    with pytest.raises(MisalignedBoundError, match="covered_through"):
        plan(None, NOW, coverage)
