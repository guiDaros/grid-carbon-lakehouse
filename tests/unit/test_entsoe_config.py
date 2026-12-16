"""ENTSO-E constants and request parameters (specs/003-entsoe-ingestion, T2a).

The EIC codes, `processType`, domain parameter names and `periodEnd` semantics were verified by the
T4 recorder run of 2026-12-16 (D-28, D-32): the parameters below are those of the recorded cases.
These tests pin what the code sends; `test_recorded_requests_equal_what_the_code_builds` ties
that to the recorded `.meta.json` files.
"""

import json
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import pytest

from gridcarbon.coverage import MisalignedBoundError, Stream
from gridcarbon.sources.entsoe.config import (
    ACTUAL_LOAD,
    CHUNK_SIZE,
    DATASETS,
    DAY_AHEAD_HORIZON,
    DAY_AHEAD_PRICE,
    GENERATION_BY_TYPE,
    MAX_GAP,
    MIN_REQUEST_INTERVAL_SECONDS,
    REPROCESSING_WINDOW,
    TOKEN_PARAM,
    ZONES,
    Dataset,
    Zone,
)
from gridcarbon.sources.entsoe.requests import request_params
from gridcarbon.windows import TimeWindow

FAKE_TOKEN = "fake-token-0123456789abcdef"  # noqa: S105 - a test value
START = datetime(2026, 12, 1, 0, tzinfo=UTC)
CHUNK = TimeWindow(START, START + timedelta(days=1))

DE_LU = ZONES[0]
FR = ZONES[1]
BY_NAME = {dataset.name: dataset for dataset in DATASETS}


def test_zones_and_datasets_follow_the_run_order() -> None:
    assert [zone.name for zone in ZONES] == ["DE-LU", "FR", "ES"]
    assert [dataset.name for dataset in DATASETS] == [
        ACTUAL_LOAD,
        GENERATION_BY_TYPE,
        DAY_AHEAD_PRICE,
    ]
    assert len(DATASETS) * len(ZONES) == 9


def test_numeric_constants() -> None:
    assert MIN_REQUEST_INTERVAL_SECONDS == 1.0
    assert (timedelta(days=7), timedelta(days=7)) == (CHUNK_SIZE, MAX_GAP)
    assert (timedelta(hours=72), timedelta(hours=48)) == (REPROCESSING_WINDOW, DAY_AHEAD_HORIZON)


def test_dataset_stream_is_its_route_and_never_a_forecast() -> None:
    assert BY_NAME[DAY_AHEAD_PRICE].stream == Stream(DAY_AHEAD_PRICE, forecast=False)


@pytest.mark.parametrize(
    ("dataset", "zone", "expected"),
    [
        pytest.param(
            ACTUAL_LOAD,
            DE_LU,
            (
                ("documentType", "A65"),
                ("processType", "A16"),
                ("outBiddingZone_Domain", DE_LU.eic),
                ("periodStart", "202612010000"),
                ("periodEnd", "202612020000"),
            ),
            id="actual-load",
        ),
        pytest.param(
            GENERATION_BY_TYPE,
            FR,
            (
                ("documentType", "A75"),
                ("processType", "A16"),
                ("in_Domain", FR.eic),
                ("periodStart", "202612010000"),
                ("periodEnd", "202612020000"),
            ),
            id="generation-by-type-has-no-psr-filter",
        ),
        pytest.param(
            DAY_AHEAD_PRICE,
            DE_LU,
            (
                ("documentType", "A44"),
                ("in_Domain", DE_LU.eic),
                ("out_Domain", DE_LU.eic),
                ("contract_MarketAgreement.type", "A01"),
                ("periodStart", "202612010000"),
                ("periodEnd", "202612020000"),
            ),
            id="day-ahead-price-has-both-domains-and-no-process-type",
        ),
    ],
)
def test_request_params_per_dataset(
    dataset: str, zone: Zone, expected: tuple[tuple[str, str], ...]
) -> None:
    assert request_params(BY_NAME[dataset], zone, CHUNK) == expected


@pytest.mark.parametrize(
    ("window", "start", "end"),
    [
        pytest.param(
            TimeWindow(datetime(2026, 1, 2, 3, tzinfo=UTC), datetime(2026, 1, 2, 4, tzinfo=UTC)),
            "202601020300",
            "202601020400",
            id="one-hour",
        ),
        pytest.param(
            TimeWindow(datetime(2026, 12, 31, 23, tzinfo=UTC), datetime(2027, 1, 1, tzinfo=UTC)),
            "202612312300",
            "202701010000",
            id="year-boundary",
        ),
        pytest.param(
            TimeWindow(START, START + CHUNK_SIZE),
            "202612010000",
            "202612080000",
            id="seven-days",
        ),
    ],
)
def test_period_format_is_utc_yyyymmddhhmm_from_the_chunk_bounds(
    window: TimeWindow, start: str, end: str
) -> None:
    params = dict(request_params(BY_NAME[ACTUAL_LOAD], DE_LU, window))

    assert params["periodStart"] == start
    assert params["periodEnd"] == end


def test_request_params_reject_a_chunk_not_on_the_hour() -> None:
    chunk = TimeWindow(START, START + timedelta(hours=1, minutes=30))

    with pytest.raises(MisalignedBoundError):
        request_params(BY_NAME[ACTUAL_LOAD], DE_LU, chunk)


def test_request_params_convert_offsets_to_utc_before_formatting() -> None:
    plus_one = timezone(timedelta(hours=1))
    chunk = TimeWindow(
        datetime(2026, 12, 1, 1, tzinfo=plus_one), datetime(2026, 12, 1, 3, tzinfo=plus_one)
    )

    params = dict(request_params(BY_NAME[ACTUAL_LOAD], DE_LU, chunk))

    assert (params["periodStart"], params["periodEnd"]) == ("202612010000", "202612010200")


@pytest.mark.parametrize("dataset", DATASETS, ids=lambda dataset: dataset.name)
@pytest.mark.parametrize("zone", ZONES, ids=lambda zone: zone.name)
def test_no_parameter_holds_the_token(dataset: Dataset, zone: Zone) -> None:
    params = request_params(dataset, zone, CHUNK)

    assert TOKEN_PARAM not in {name for name, _ in params}
    # The transport adds the token; a fake one must not be reachable from the parameters.
    assert all(FAKE_TOKEN not in name and FAKE_TOKEN not in value for name, value in params)
    assert all(TOKEN_PARAM.lower() not in name.lower() for name, _ in params)


RECORDED = Path(__file__).resolve().parents[1] / "fixtures" / "entsoe"
EXPECT_DATA = sorted(
    p.name.removesuffix(".meta.json")
    for p in RECORDED.glob("*.meta.json")
    if json.loads(p.read_bytes())["expect"] == "data"
)


@pytest.mark.parametrize("case", EXPECT_DATA)
def test_recorded_requests_equal_what_the_code_builds(case: str) -> None:
    meta = json.loads((RECORDED / f"{case}.meta.json").read_bytes())
    zone = next(z for z in ZONES if z.name == meta["zone"])
    dataset = BY_NAME[meta["dataset"]]
    recorded = [tuple(pair) for pair in meta["params"]]
    start = datetime.strptime(dict(recorded)["periodStart"], "%Y%m%d%H%M").replace(tzinfo=UTC)
    end = datetime.strptime(dict(recorded)["periodEnd"], "%Y%m%d%H%M").replace(tzinfo=UTC)

    assert list(request_params(dataset, zone, TimeWindow(start, end))) == recorded
