"""Open-Meteo parser (specs/004, T5, FR-8 to FR-10, D-9, D-10, AC-9 to AC-12, AC-26).

Recorded bodies from `tests/fixtures/openmeteo/`, and hand-written JSON in the same shape for
the cases the recorder did not meet.
"""

import hashlib
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from gridcarbon.hashing import row_value_hash
from gridcarbon.sources.openmeteo.config import (
    EXPECTED_UNITS,
    HOUR_FORMAT,
    VARIABLE_NAMES,
    ZONES,
    Zone,
)
from gridcarbon.sources.openmeteo.parser import ParsedChunk, ParseError, parse_chunk
from gridcarbon.windows import TimeWindow

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "openmeteo"
HOUR = timedelta(hours=1)
# Source times 2026-12-31T22:00 to 2027-01-01T02:00: the rows cross midnight and the year.
FIRST = datetime(2026, 12, 31, 22, tzinfo=UTC)
TIMES = [(FIRST + n * HOUR).strftime(HOUR_FORMAT) for n in range(5)]
WINDOW = TimeWindow(FIRST + HOUR, FIRST + 3 * HOUR)  # rows 23:00 and 00:00
FR = ZONES[3]
T, W10, W100, RAD, CLOUD = VARIABLE_NAMES


def document(**changes: object) -> dict[str, object]:
    """Distinct values per variable and time: `base + index`."""
    bases = {T: 10, W10: 20, W100: 30, RAD: 100, CLOUD: 40}
    hourly: dict[str, object] = {"time": list(TIMES)}
    for name, base in bases.items():
        hourly[name] = [base + n for n in range(len(TIMES))]
    hourly.update(changes)
    return {
        "utc_offset_seconds": 0,
        "hourly_units": {"time": "iso8601", **EXPECTED_UNITS},
        "hourly": hourly,
    }


def body(doc: object) -> bytes:
    return json.dumps(doc).encode()


def with_value(name: str, index: int, value: object) -> bytes:
    doc = document()
    hourly = doc["hourly"]
    assert isinstance(hourly, dict)
    hourly[name][index] = value
    return body(doc)


def parse(data: bytes, window: TimeWindow = WINDOW, zone: Zone = FR) -> ParsedChunk:
    return parse_chunk(zone, window, data)


def fixture(case: str) -> tuple[bytes, Zone, TimeWindow]:
    """A recorded body with the zone and window it was requested with."""
    meta = json.loads((FIXTURES / f"{case}.meta.json").read_text(encoding="utf-8"))
    params = dict(meta["params"])
    start, end = (
        datetime.strptime(params[name], HOUR_FORMAT).replace(tzinfo=UTC)
        for name in ("start_hour", "end_hour")
    )
    zone = next(zone for zone in ZONES if zone.name == meta["zone"])
    return (FIXTURES / f"{case}.json").read_bytes(), zone, TimeWindow(start, end)


SLUGS = ["ciso", "erco", "de_lu", "fr", "es"]


@pytest.mark.parametrize("slug", SLUGS)
@pytest.mark.parametrize(("kind", "hours"), [("forecast", 120), ("historical", 72)])
def test_recorded_responses_give_one_aligned_row_per_hour(kind: str, hours: int, slug: str) -> None:
    data, zone, window = fixture(f"{kind}_{slug}")

    parsed = parse(data, window, zone)

    assert (parsed.rows_read, parsed.rows_skipped, parsed.quarantine) == (hours, 0, ())
    assert [row.period_start_utc for row in parsed.silver] == [
        window.start + n * HOUR for n in range(hours)
    ]
    hourly = json.loads(data)["hourly"]
    for index, row in enumerate(parsed.silver):
        assert row.zone == zone.name
        assert row.units == ("°C", "m/s", "m/s", "W/m²", "%")
        assert row.values == (
            hourly[T][index],
            hourly[W10][index],
            hourly[W100][index],
            hourly[RAD][index + 1],
            hourly[CLOUD][index],
        )
        assert row.value_hash == row_value_hash(row.values, row.units)


@pytest.mark.parametrize("case", ["probe_historical_2016_fr", "probe_historical_2021_ciso"])
def test_recorded_hours_with_a_null_are_skipped_and_give_no_data(case: str) -> None:
    data, zone, window = fixture(case)

    parsed = parse(data, window, zone)

    assert (parsed.rows_read, parsed.rows_skipped) == (23, 23)
    assert (parsed.silver, parsed.quarantine) == ((), ())


@pytest.mark.parametrize(
    "case",
    ["probe_historical_2015_ciso", "probe_historical_far_future_ciso"],
)
def test_a_recorded_400_body_is_never_parsed_as_data(case: str) -> None:
    data, zone, window = fixture(case)

    with pytest.raises(ParseError) as caught:
        parse(data, window, zone)

    assert "out of allowed range" not in str(caught.value)
    assert caught.value.__context__ is None


def test_the_recorded_unknown_variable_body_fails_too() -> None:
    data = (FIXTURES / "bad_request_unknown_variable.json").read_bytes()

    with pytest.raises(ParseError):
        parse(data)


def test_alignment_across_midnight_and_at_the_window_edges() -> None:
    parsed = parse(body(document()))

    # 22:00 is before the window; 01:00 gives only the radiation of 00:00; 02:00 is unused.
    assert [(row.period_start_utc, row.values) for row in parsed.silver] == [
        (datetime(2026, 12, 31, 23, tzinfo=UTC), (11.0, 21.0, 31.0, 102.0, 41.0)),
        (datetime(2027, 1, 1, tzinfo=UTC), (12.0, 22.0, 32.0, 103.0, 42.0)),
    ]
    assert parsed.rows_read == 2


def test_the_last_source_time_produces_no_row() -> None:
    parsed = parse(body(document()), TimeWindow(FIRST, FIRST + 4 * HOUR))

    assert [row.period_start_utc for row in parsed.silver] == [FIRST + n * HOUR for n in range(4)]


@pytest.mark.parametrize(
    ("name", "index"),
    # Index 1 is the row 23:00; its radiation is at index 2.
    [(T, 1), (W10, 1), (W100, 1), (CLOUD, 1), (RAD, 2)],
)
def test_one_null_skips_that_hour_only(name: str, index: int) -> None:
    parsed = parse(with_value(name, index, None))

    assert (parsed.rows_read, parsed.rows_skipped, parsed.quarantine) == (2, 1, ())
    assert [row.period_start_utc.hour for row in parsed.silver] == [0]


def test_a_radiation_null_at_the_first_source_time_skips_nothing() -> None:
    parsed = parse(with_value(RAD, 1, None))  # the radiation of 22:00, outside the window

    assert (parsed.rows_skipped, len(parsed.silver)) == (0, 2)


def test_all_hours_null_is_no_data() -> None:
    parsed = parse(body(document(**{T: [None] * 5})))

    assert (parsed.rows_read, parsed.rows_skipped, parsed.silver) == (2, 2, ())


@pytest.mark.parametrize(
    ("name", "value"),
    [
        (T, -90.1),
        (T, 60.1),
        (W10, -0.1),
        (W100, 150.1),
        (RAD, 1500.1),
        (CLOUD, 101),
        (T, "11"),
        (T, True),
        (T, float("nan")),
        (T, float("inf")),
        (T, 10**400),
        (T, [1]),
    ],
)
def test_an_invalid_value_quarantines_its_hour_only(name: str, value: object) -> None:
    index = 2 if name == RAD else 1
    data = with_value(name, index, value)

    parsed = parse(data)

    assert [row.period_start_utc.hour for row in parsed.silver] == [0]
    (record,) = parsed.quarantine
    assert (record.route, record.reason, record.page_offset) == (
        "weather_hourly",
        "invalid_record",
        0,
    )
    assert record.detail is not None
    assert record.detail.startswith(f"{name}:")
    assert record.payload_hash == hashlib.sha256(data).hexdigest()
    stored = json.loads(record.record)
    assert (stored["zone"], stored["time"], stored["radiation_time"]) == ("FR", TIMES[1], TIMES[2])


def test_a_null_wins_over_an_invalid_value_in_the_same_hour() -> None:
    doc = document()
    hourly = doc["hourly"]
    assert isinstance(hourly, dict)
    hourly[T][1] = None
    hourly[W10][1] = -5

    parsed = parse(body(doc))

    assert (parsed.rows_skipped, parsed.quarantine) == (1, ())


def test_range_limits_are_accepted_and_minus_zero_is_zero() -> None:
    data = body(document(**{T: [-90] * 5, W10: [-0.0] * 5, RAD: [1500] * 5, CLOUD: [100] * 5}))

    first = parse(data).silver[0]

    assert str(first.values[1]) == "0.0"
    assert (first.values[0], first.values[3], first.values[4]) == (-90.0, 1500.0, 100.0)


def broken(change: str) -> bytes:
    doc = document()
    hourly, units = doc["hourly"], doc["hourly_units"]
    assert isinstance(hourly, dict)
    assert isinstance(units, dict)
    match change:
        case "not-utf8":
            return b"\xff" + body(doc)
        case "not-json":
            return body(doc)[:-1]
        case "not-object":
            return body([doc])
        case "too-deep":
            return b"[" * 100_000
        case "error":
            doc["error"] = True
        case "offset":
            doc["utc_offset_seconds"] = 3600
        case "offset-bool":
            doc["utc_offset_seconds"] = False
        case "no-hourly":
            del doc["hourly"]
        case "no-units":
            del doc["hourly_units"]
        case "no-time":
            del hourly["time"]
        case "no-variable":
            del hourly[W100]
        case "no-unit":
            del units[W100]
        case "other-unit":
            units[W10] = "km/h"
        case "short-array":
            hourly[CLOUD] = hourly[CLOUD][:-1]
        case "bad-time":
            hourly["time"][2] = "2026-13-01T00:00"
        case "half-hour":
            hourly["time"][2] = "2027-01-01T00:30"
        case "hole":
            hourly["time"][4] = "2027-01-01T03:00"
        case "repeated":
            hourly["time"][3] = hourly["time"][2]
        case "starts-late":
            for name in hourly:
                hourly[name] = hourly[name][2:]
        case "ends-early":
            for name in hourly:
                hourly[name] = hourly[name][:3]
        case "empty":
            for name in hourly:
                hourly[name] = []
        case _:
            raise AssertionError(change)
    return body(doc)


@pytest.mark.parametrize(
    "change",
    [
        "not-utf8",
        "not-json",
        "not-object",
        "too-deep",
        "error",
        "offset",
        "offset-bool",
        "no-hourly",
        "no-units",
        "no-time",
        "no-variable",
        "no-unit",
        "other-unit",
        "short-array",
        "bad-time",
        "half-hour",
        "hole",
        "repeated",
        "starts-late",
        "ends-early",
        "empty",
    ],
)
def test_a_broken_response_fails_the_chunk(change: str) -> None:
    with pytest.raises(ParseError) as caught:
        parse(broken(change))

    assert caught.value.__context__ is None


def test_the_same_body_parses_to_the_same_result() -> None:
    data = with_value(T, 1, "bad")

    assert parse(data) == parse(data)
