"""EIA request parameters (specs/002, T4): FR-3, AC-15 (parameters), AC-16."""

from datetime import UTC, datetime

import pytest

from gridcarbon.coverage import Stream
from gridcarbon.sources.eia.config import PAGE_LENGTH
from gridcarbon.sources.eia.planner import (
    FUEL_TYPE,
    INTERCHANGE,
    REGION_FORECAST,
    REGION_REALISED,
    STREAMS,
    plan,
)
from gridcarbon.sources.eia.requests import Params, data_url, request_params
from gridcarbon.windows import TimeWindow

WINDOW = TimeWindow(datetime(2026, 1, 1, 0, tzinfo=UTC), datetime(2026, 1, 1, 3, tzinfo=UTC))


def values(params: Params, name: str) -> list[str]:
    return [value for key, value in params if key == name]


def facets(params: Params) -> dict[str, list[str]]:
    return {name: values(params, name) for name, _ in params if name.startswith("facets[")}


def sort_columns(params: Params) -> list[str]:
    return [value for name, value in params if name.endswith("[column]")]


@pytest.mark.parametrize(
    ("stream", "expected_facets", "expected_sort"),
    [
        (
            REGION_REALISED,
            {"facets[respondent][]": ["CISO", "ERCO"], "facets[type][]": ["D", "NG"]},
            ["period", "respondent", "type"],
        ),
        (
            REGION_FORECAST,
            {"facets[respondent][]": ["CISO", "ERCO"], "facets[type][]": ["DF"]},
            ["period", "respondent", "type"],
        ),
        (
            FUEL_TYPE,
            {"facets[respondent][]": ["CISO", "ERCO"]},
            ["period", "respondent", "fueltype"],
        ),
        (
            INTERCHANGE,
            {"facets[fromba][]": ["CISO", "ERCO"]},
            ["period", "fromba", "toba"],
        ),
    ],
)
def test_parameters_of_each_stream(
    stream: Stream, expected_facets: dict[str, list[str]], expected_sort: list[str]
) -> None:
    params = request_params(stream, WINDOW)

    assert facets(params) == expected_facets
    assert sort_columns(params) == expected_sort
    assert [value for name, value in params if name.endswith("[direction]")] == ["asc"] * 3
    assert values(params, "frequency") == ["hourly"]
    assert values(params, "data[0]") == ["value"]
    assert values(params, "start") == ["2026-01-01T01"]
    assert values(params, "end") == ["2026-01-01T03"]
    assert values(params, "offset") == ["0"]
    assert values(params, "length") == [str(PAGE_LENGTH)]
    assert not values(params, "api_key")


def test_interchange_is_filtered_by_fromba_only() -> None:
    names = {name for name, _ in request_params(INTERCHANGE, WINDOW)}
    assert "facets[fromba][]" in names
    assert "facets[toba][]" not in names
    assert "facets[respondent][]" not in names


def test_forecast_is_a_separate_request_up_to_72_hours_after_a_regular_run() -> None:
    now = datetime(2026, 1, 10, 12, 30, tzinfo=UTC)
    coverage = {
        (route, respondent): datetime(2026, 1, 10, 11, tzinfo=UTC)
        for route in ("region-data", "fuel-type-data", "interchange-data")
        for respondent in ("CISO", "ERCO")
    }
    for stream_plan in plan(None, now, coverage).streams:
        params = request_params(stream_plan.stream, stream_plan.chunks[-1])
        if stream_plan.stream.forecast:
            assert values(params, "facets[type][]") == ["DF"]
            assert values(params, "end") == ["2026-01-13T12"]
        else:
            assert "DF" not in values(params, "facets[type][]")
            assert values(params, "end") == ["2026-01-10T12"]


def test_backfill_forecast_request_stays_within_the_window() -> None:
    requested = TimeWindow(datetime(2026, 1, 5, tzinfo=UTC), datetime(2026, 1, 6, tzinfo=UTC))
    for stream_plan in plan(requested, datetime(2026, 1, 10, tzinfo=UTC), {}).streams:
        params = request_params(stream_plan.stream, stream_plan.chunks[-1])
        assert values(params, "end") == ["2026-01-06T00"]


def test_offset_and_length_are_sent() -> None:
    params = request_params(FUEL_TYPE, WINDOW, offset=20, length=10)
    assert (values(params, "offset"), values(params, "length")) == (["20"], ["10"])


@pytest.mark.parametrize(("offset", "length"), [(-1, 10), (0, 0), (0, PAGE_LENGTH + 1)])
def test_bad_page_is_refused(offset: int, length: int) -> None:
    with pytest.raises(ValueError, match="offset must be"):
        request_params(FUEL_TYPE, WINDOW, offset=offset, length=length)


def test_only_region_data_has_a_forecast_stream() -> None:
    with pytest.raises(ValueError, match="forecast"):
        request_params(Stream("fuel-type-data", forecast=True), WINDOW)


def test_data_urls() -> None:
    assert [data_url(stream.route) for stream in STREAMS][-2:] == [
        "https://api.eia.gov/v2/electricity/rto/fuel-type-data/data/",
        "https://api.eia.gov/v2/electricity/rto/interchange-data/data/",
    ]
