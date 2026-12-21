"""ENTSO-E window planner (specs/003-entsoe-ingestion, T2b): pure, fake `now`, no network."""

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
    PlanError,
    advance,
    coverage_chunk,
)
from gridcarbon.sources.entsoe.config import (
    ACTUAL_LOAD,
    CHUNK_SIZE,
    DATASETS,
    DAY_AHEAD_HORIZON,
    DAY_AHEAD_PRICE,
    GENERATION_BY_TYPE,
    MAX_GAP,
    REPROCESSING_WINDOW,
    ZONES,
)
from gridcarbon.sources.entsoe.planner import Plan, chunk, plan
from gridcarbon.windows import TimeWindow

HOUR_NOW = datetime(2026, 12, 6, 12, tzinfo=UTC)
NOW = HOUR_NOW + timedelta(minutes=34, seconds=56, microseconds=789)


def coverage_at(
    covered_through: datetime, **overrides: datetime
) -> dict[tuple[str, str], datetime]:
    """Every configured (dataset, zone) at `covered_through`.

    `overrides` keys are `<dataset>__<zone>` with `-` in the zone written as `_`.
    """
    coverage = {
        (dataset.name, zone.name): covered_through for dataset in DATASETS for zone in ZONES
    }
    for key, value in overrides.items():
        dataset, zone = key.split("__")
        coverage[(dataset, zone.replace("_", "-"))] = value
    return coverage


def windows(result: Plan, dataset: str) -> set[TimeWindow]:
    return {pair.window for pair in result.pairs if pair.dataset.name == dataset}


# --- Shape ----------------------------------------------------------------------------------


@pytest.mark.parametrize("requested", [None, TimeWindow(HOUR_NOW - timedelta(days=1), HOUR_NOW)])
def test_every_mode_plans_nine_pairs_in_run_order(requested: TimeWindow | None) -> None:
    result = plan(requested, NOW, coverage_at(HOUR_NOW - HOUR))

    assert [(p.dataset.name, p.zone.name) for p in result.pairs] == [
        (dataset.name, zone.name) for dataset in DATASETS for zone in ZONES
    ]
    assert len(result.pairs) == 9


# --- Regular run: end -----------------------------------------------------------------------


@pytest.mark.parametrize(
    "now",
    [
        HOUR_NOW,
        HOUR_NOW + timedelta(microseconds=1),
        NOW,
        HOUR_NOW + HOUR - timedelta(microseconds=1),
        datetime(2026, 12, 6, 13, 34, tzinfo=timezone(timedelta(hours=1))),
        datetime(2026, 12, 6, 18, 0, tzinfo=timezone(timedelta(hours=5, minutes=30))),
    ],
)
def test_regular_end_is_now_floored_to_the_utc_hour(now: datetime) -> None:
    result = plan(None, now, coverage_at(HOUR_NOW - HOUR))

    assert result.mode is Mode.REGULAR
    assert result.requested is None
    assert result.effective.end == HOUR_NOW


# --- Regular run: start (FR-4, AC-4) --------------------------------------------------------


@pytest.mark.parametrize(
    ("hours_behind", "expected_start"),
    [
        # `hours_behind` is end - (covered_through + 1h), the hours not yet covered.
        pytest.param(0, HOUR_NOW - REPROCESSING_WINDOW, id="fully-covered-repulls-72h"),
        pytest.param(10, HOUR_NOW - REPROCESSING_WINDOW, id="less-than-72h-behind"),
        pytest.param(72, HOUR_NOW - REPROCESSING_WINDOW, id="exactly-72h-behind"),
        pytest.param(73, HOUR_NOW - timedelta(hours=73), id="73h-behind-more-than-72h"),
        pytest.param(100, HOUR_NOW - timedelta(hours=100), id="100h-behind-more-than-72h"),
    ],
)
def test_regular_start_is_coverage_plus_1h_capped_at_end_minus_72h(
    hours_behind: int, expected_start: datetime
) -> None:
    covered_through = HOUR_NOW - timedelta(hours=hours_behind) - HOUR

    result = plan(None, NOW, coverage_at(covered_through))

    assert result.effective == TimeWindow(expected_start, HOUR_NOW)


def test_regular_start_uses_the_minimum_coverage_over_datasets_and_zones() -> None:
    oldest = HOUR_NOW - timedelta(hours=120)
    coverage = coverage_at(
        HOUR_NOW - HOUR,
        actual_load__FR=HOUR_NOW - timedelta(hours=90),
        day_ahead_price__ES=oldest,
        generation_by_type__DE_LU=HOUR_NOW - timedelta(hours=100),
    )

    result = plan(None, NOW, coverage)

    assert result.effective.start == oldest + HOUR


def test_regular_coverage_of_pairs_not_configured_is_ignored() -> None:
    coverage = coverage_at(HOUR_NOW - HOUR)
    coverage[(ACTUAL_LOAD, "NL")] = HOUR_NOW - timedelta(days=30)
    coverage[("forecast_load", "FR")] = HOUR_NOW - timedelta(days=30)

    result = plan(None, NOW, coverage)

    assert result.effective.start == HOUR_NOW - REPROCESSING_WINDOW


def test_regular_without_any_coverage_fails_and_asks_for_a_backfill() -> None:
    with pytest.raises(MissingCoverageError, match="run a backfill"):
        plan(None, NOW, {})


def test_regular_with_one_pair_missing_fails_and_names_that_pair() -> None:
    coverage = coverage_at(HOUR_NOW - HOUR)
    del coverage[(DAY_AHEAD_PRICE, "ES")]

    with pytest.raises(MissingCoverageError, match="day_ahead_price/ES") as excinfo:
        plan(None, NOW, coverage)

    assert "DE-LU" not in str(excinfo.value)
    assert "actual_load" not in str(excinfo.value)


def test_regular_with_two_pairs_missing_names_both() -> None:
    coverage = coverage_at(HOUR_NOW - HOUR)
    del coverage[(ACTUAL_LOAD, "FR")]
    del coverage[(GENERATION_BY_TYPE, "ES")]

    with pytest.raises(MissingCoverageError) as excinfo:
        plan(None, NOW, coverage)

    assert "actual_load/FR" in str(excinfo.value)
    assert "generation_by_type/ES" in str(excinfo.value)


# --- Regular run: gap rule (D-7, AC-5) ------------------------------------------------------


def test_regular_gap_of_exactly_7_days_is_accepted() -> None:
    result = plan(None, NOW, coverage_at(HOUR_NOW - MAX_GAP - HOUR))

    assert result.effective == TimeWindow(HOUR_NOW - MAX_GAP, HOUR_NOW)


def test_regular_gap_of_7_days_plus_1h_fails_and_asks_for_a_backfill() -> None:
    with pytest.raises(GapTooLargeError, match="run a backfill"):
        plan(None, NOW, coverage_at(HOUR_NOW - MAX_GAP - 2 * HOUR))


def test_regular_gap_is_measured_from_the_minimum_coverage() -> None:
    coverage = coverage_at(HOUR_NOW - HOUR, generation_by_type__ES=HOUR_NOW - MAX_GAP - 2 * HOUR)

    with pytest.raises(GapTooLargeError):
        plan(None, NOW, coverage)


def test_plan_errors_share_the_coverage_family() -> None:
    assert issubclass(MissingCoverageError, PlanError)
    assert issubclass(GapTooLargeError, PlanError)
    assert issubclass(FutureEndError, PlanError)


# --- Backfill (FR-2, FR-3, AC-2, AC-3) ------------------------------------------------------


def test_backfill_effective_window_is_padded_72h_before_start() -> None:
    requested = TimeWindow(datetime(2026, 12, 1, tzinfo=UTC), datetime(2026, 12, 1, 3, tzinfo=UTC))

    result = plan(requested, NOW, {})

    assert result.mode is Mode.BACKFILL
    assert result.requested == requested
    assert result.effective == TimeWindow(requested.start - REPROCESSING_WINDOW, requested.end)


def test_backfill_ignores_coverage_and_the_gap_rule() -> None:
    requested = TimeWindow(HOUR_NOW - timedelta(days=60), HOUR_NOW - timedelta(days=59))

    result = plan(requested, NOW, coverage_at(HOUR_NOW - timedelta(days=90)))

    assert result.effective.start == requested.start - REPROCESSING_WINDOW


def test_backfill_end_equal_to_the_current_hour_is_accepted() -> None:
    result = plan(TimeWindow(HOUR_NOW - timedelta(days=1), HOUR_NOW), NOW, {})

    assert result.effective.end == HOUR_NOW


def test_backfill_end_one_hour_after_the_current_hour_is_rejected() -> None:
    requested = TimeWindow(HOUR_NOW - timedelta(days=1), HOUR_NOW + HOUR)

    with pytest.raises(FutureEndError) as excinfo:
        plan(requested, NOW, {})

    assert "--end" in str(excinfo.value)
    assert HOUR_NOW.isoformat() in str(excinfo.value)


@pytest.mark.parametrize(
    "requested",
    [
        pytest.param(TimeWindow(HOUR_NOW - timedelta(days=1, minutes=30), HOUR_NOW), id="start"),
        pytest.param(
            TimeWindow(HOUR_NOW - timedelta(days=1), HOUR_NOW - timedelta(seconds=1)), id="end"
        ),
    ],
)
def test_backfill_bounds_not_on_an_exact_hour_are_rejected(requested: TimeWindow) -> None:
    with pytest.raises(MisalignedBoundError, match="exact UTC hour"):
        plan(requested, NOW, {})


# --- Day-ahead horizon (D-16, FR-17, AC-29, AC-30) ------------------------------------------


def test_regular_day_ahead_runs_to_end_plus_48h_and_the_others_to_end() -> None:
    result = plan(None, NOW, coverage_at(HOUR_NOW - HOUR))
    start = result.effective.start

    assert windows(result, DAY_AHEAD_PRICE) == {TimeWindow(start, HOUR_NOW + DAY_AHEAD_HORIZON)}
    assert windows(result, ACTUAL_LOAD) == {result.effective}
    assert windows(result, GENERATION_BY_TYPE) == {result.effective}


def test_backfill_day_ahead_never_goes_past_the_effective_window() -> None:
    result = plan(TimeWindow(HOUR_NOW - timedelta(days=2), HOUR_NOW), NOW, {})

    assert all(pair.window == result.effective for pair in result.pairs)
    assert all(c.end <= result.effective.end for pair in result.pairs for c in pair.chunks)


# --- Chunks (FR-5) --------------------------------------------------------------------------

START = datetime(2026, 11, 1, tzinfo=UTC)


@pytest.mark.parametrize(
    ("length", "expected_sizes"),
    [
        pytest.param(HOUR, [HOUR], id="1h"),
        pytest.param(timedelta(hours=23), [timedelta(hours=23)], id="under-1-day"),
        pytest.param(CHUNK_SIZE, [CHUNK_SIZE], id="exactly-7-days"),
        pytest.param(CHUNK_SIZE + HOUR, [CHUNK_SIZE, HOUR], id="7-days-plus-1h"),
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


def test_plan_chunks_each_pair_window_and_day_ahead_can_need_two() -> None:
    result = plan(None, NOW, coverage_at(HOUR_NOW - MAX_GAP - HOUR))  # 7-day window

    assert all(pair.chunks == chunk(pair.window) for pair in result.pairs)
    counts = {pair.dataset.name: len(pair.chunks) for pair in result.pairs}
    assert counts == {ACTUAL_LOAD: 1, GENERATION_BY_TYPE: 1, DAY_AHEAD_PRICE: 2}


def test_regular_default_window_needs_one_chunk_for_every_pair() -> None:
    result = plan(None, NOW, coverage_at(HOUR_NOW - HOUR))  # 72 h, A44 120 h

    assert [len(pair.chunks) for pair in result.pairs] == [1] * 9


# --- Coverage chunk, clipped to the run's end (FR-14, AC-18, AC-29) -------------------------


def test_coverage_chunk_inside_the_run_is_unchanged() -> None:
    inside = TimeWindow(HOUR_NOW - timedelta(days=1), HOUR_NOW)

    assert coverage_chunk(inside, HOUR_NOW) == inside


def test_coverage_chunk_straddling_end_is_clipped_to_it() -> None:
    straddling = TimeWindow(HOUR_NOW - timedelta(hours=10), HOUR_NOW + DAY_AHEAD_HORIZON)

    clipped = coverage_chunk(straddling, HOUR_NOW)

    assert clipped == TimeWindow(straddling.start, HOUR_NOW)
    assert clipped is not None
    assert advance(clipped, None).covered_through == HOUR_NOW - HOUR


@pytest.mark.parametrize("offset", [timedelta(0), HOUR, timedelta(days=1)])
def test_coverage_chunk_starting_at_or_after_end_makes_no_call(offset: timedelta) -> None:
    beyond = TimeWindow(HOUR_NOW + offset, HOUR_NOW + offset + timedelta(days=1))

    assert coverage_chunk(beyond, HOUR_NOW) is None


def test_second_day_ahead_chunk_of_a_regular_run_never_moves_coverage_past_end_minus_1h() -> None:
    result = plan(None, NOW, coverage_at(HOUR_NOW - MAX_GAP - HOUR))
    (price_pair,) = [p for p in result.pairs if p.dataset.name == DAY_AHEAD_PRICE][:1]
    current = HOUR_NOW - MAX_GAP - HOUR

    for piece in price_pair.chunks:
        clipped = coverage_chunk(piece, result.effective.end)
        if clipped is not None:
            decision = advance(clipped, current)
            assert decision.outcome is AdvanceOutcome.ADVANCED
            current = decision.covered_through

    assert current == HOUR_NOW - HOUR


def test_coverage_chunk_rejects_an_unaligned_end() -> None:
    with pytest.raises(MisalignedBoundError):
        coverage_chunk(TimeWindow(START, START + HOUR), START + timedelta(minutes=30))
