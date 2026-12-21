"""Open-Meteo window planner (specs/004, T2, FR-2 to FR-5, AC-2 to AC-6)."""

from datetime import UTC, datetime, timedelta, timezone

import pytest

from gridcarbon.coverage import (
    FutureEndError,
    GapTooLargeError,
    MisalignedBoundError,
    MissingCoverageError,
    Mode,
)
from gridcarbon.sources.openmeteo.config import ZONES
from gridcarbon.sources.openmeteo.planner import plan
from gridcarbon.sources.openmeteo.requests import request_params
from gridcarbon.windows import TimeWindow

NOW = datetime(2026, 12, 21, 9, 30, tzinfo=UTC)
END = datetime(2026, 12, 21, 9, tzinfo=UTC)
HOUR = timedelta(hours=1)
NAMES = [zone.name for zone in ZONES]


def coverage(through: datetime) -> dict[tuple[str, str], datetime]:
    return {("weather_hourly", name): through for name in NAMES}


def test_a_regular_run_is_one_chunk_per_zone_from_72_hours_back_to_48_ahead() -> None:
    planned = plan(None, NOW, coverage(END - HOUR))

    assert planned.mode is Mode.REGULAR
    assert planned.requested is None
    assert planned.effective == TimeWindow(END - 72 * HOUR, END)
    assert [zone_plan.zone.name for zone_plan in planned.zones] == NAMES
    for zone_plan in planned.zones:
        assert zone_plan.chunks == (TimeWindow(END - 72 * HOUR, END + 48 * HOUR),)
        params = dict(request_params(zone_plan.zone, zone_plan.chunks[0]))
        assert params["start_hour"] == "2026-12-18T09:00"
        assert params["end_hour"] == "2026-12-23T09:00"
        assert not {"past_days", "forecast_days"} & params.keys()


def test_the_least_covered_zone_sets_the_start() -> None:
    covered = coverage(END - HOUR)
    covered["weather_hourly", "FR"] = END - 100 * HOUR

    assert plan(None, NOW, covered).effective.start == END - 99 * HOUR


def test_a_zone_without_a_watermark_is_named() -> None:
    covered = coverage(END - HOUR)
    del covered["weather_hourly", "DE-LU"]

    with pytest.raises(MissingCoverageError, match="weather_hourly/DE-LU"):
        plan(None, NOW, covered)


def test_a_gap_of_exactly_7_days_passes_and_one_hour_more_fails() -> None:
    exactly = END - timedelta(days=7) - HOUR

    assert plan(None, NOW, coverage(exactly)).effective.start == exactly + HOUR
    with pytest.raises(GapTooLargeError):
        plan(None, NOW, coverage(exactly - HOUR))


def test_a_backfill_is_padded_by_72_hours_and_split_into_7_days() -> None:
    requested = TimeWindow(datetime(2026, 12, 1, tzinfo=UTC), datetime(2026, 12, 12, tzinfo=UTC))

    planned = plan(requested, NOW, {})

    padded = datetime(2026, 11, 28, tzinfo=UTC)
    boundary = padded + timedelta(days=7)
    assert planned.mode is Mode.BACKFILL
    assert planned.requested == requested
    assert planned.effective == TimeWindow(padded, requested.end)
    for zone_plan in planned.zones:
        assert zone_plan.chunks == (
            TimeWindow(padded, boundary),
            TimeWindow(boundary, requested.end),
        )


def test_an_end_at_the_current_hour_passes_and_one_hour_later_fails() -> None:
    assert plan(TimeWindow(END - HOUR, END), NOW, {}).effective.end == END
    with pytest.raises(FutureEndError):
        plan(TimeWindow(END - HOUR, END + HOUR), NOW, {})


def test_an_unaligned_bound_fails() -> None:
    requested = TimeWindow(END - 2 * HOUR + timedelta(minutes=30), END)

    with pytest.raises(MisalignedBoundError):
        plan(requested, NOW, {})


def test_now_in_another_offset_gives_the_same_plan() -> None:
    elsewhere = NOW.astimezone(timezone(timedelta(hours=-8)))

    assert plan(None, elsewhere, coverage(END - HOUR)) == plan(None, NOW, coverage(END - HOUR))
