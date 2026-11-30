from dataclasses import FrozenInstanceError
from datetime import UTC, datetime, timedelta, timezone

import pytest

from gridcarbon.windows import TimeWindow, WindowError, parse_window

START = "2024-01-01T00:00:00Z"
END = "2024-01-02T00:00:00Z"
ARGUMENTS = ["--start", "--end"]


def parse_with(argument: str, value: str) -> TimeWindow:
    """Parse a window in which only `argument` has the value under test."""
    if argument == "--start":
        return parse_window(value, END)
    return parse_window(START, value)


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("2024-03-10T05:30:00+01:00", datetime(2024, 3, 10, 4, 30, tzinfo=UTC)),
        ("2024-03-09T23:30:00-05:00", datetime(2024, 3, 10, 4, 30, tzinfo=UTC)),
        ("2024-03-10T10:00:00+05:30", datetime(2024, 3, 10, 4, 30, tzinfo=UTC)),
        ("2024-03-10T04:30:00+00:00", datetime(2024, 3, 10, 4, 30, tzinfo=UTC)),
    ],
)
def test_offset_is_converted_to_the_same_instant_in_utc(value: str, expected: datetime) -> None:
    window = parse_window(value, "2024-03-11T00:00:00Z")

    assert window.start == expected
    assert window.start.utcoffset() == timedelta(0)
    assert window.start.tzinfo is UTC


def test_both_bounds_are_converted_to_utc() -> None:
    window = parse_window("2024-01-01T01:00:00+01:00", "2024-01-01T21:00:00-05:00")

    assert window.start.isoformat() == "2024-01-01T00:00:00+00:00"
    assert window.end.isoformat() == "2024-01-02T02:00:00+00:00"


def test_z_suffix_is_accepted() -> None:
    window = parse_window(START, END)

    assert window.start == datetime(2024, 1, 1, tzinfo=UTC)
    assert window.end == datetime(2024, 1, 2, tzinfo=UTC)
    assert window.start.tzinfo is UTC


@pytest.mark.parametrize(
    "value",
    [
        "2024-01-01T00Z",
        "2024-01-01T00:00Z",
        "2024-01-01T00:00:00.000000Z",
        "2024-01-01T00:00:00,0Z",
        "2024-01-01T01:00:00+01",
        "2024-01-01T01:00:00+0100",
        "20240101T000000Z",
        "2024-W01-1T00:00Z",
    ],
)
def test_other_iso_8601_forms_are_accepted(value: str) -> None:
    assert parse_window(value, END).start == datetime(2024, 1, 1, tzinfo=UTC)


@pytest.mark.parametrize("argument", ARGUMENTS)
def test_space_separator_is_accepted(argument: str) -> None:
    window = parse_with(argument, "2024-01-01 12:00:00Z")

    parsed = window.start if argument == "--start" else window.end
    assert parsed == datetime(2024, 1, 1, 12, tzinfo=UTC)


def test_bounds_need_no_hour_alignment() -> None:
    window = parse_window("2024-01-01T00:07:30.000001Z", "2024-01-01T00:07:30.000002Z")

    assert window.end - window.start == timedelta(microseconds=1)


@pytest.mark.parametrize("argument", ARGUMENTS)
@pytest.mark.parametrize("value", ["2024-01-01T12:00:00", "2024-01-01T12:00"])
def test_naive_datetime_is_rejected(argument: str, value: str) -> None:
    with pytest.raises(WindowError, match=f"^{argument} '{value}' has no UTC offset"):
        parse_with(argument, value)


@pytest.mark.parametrize("argument", ARGUMENTS)
@pytest.mark.parametrize(
    "value",
    [
        "",
        "yesterday",
        "1704067200",
        "01/01/2024 00:00",
        "2024-01-01",
        # Accepted by `datetime.fromisoformat`, but not ISO-8601 or silently misread.
        "2024-01-01x12:00:00Z",
        "2024-01-01  12:00:00Z",
        "2024-01-01+05:00",
        "2024-01-01T12:00:00 +01:00",
        "2024-01-01T12:00\x00Z",
        "2024-01-01T12.5Z",
        "2024-01-01T12:30.5Z",
        "2024-01-01T12:00:00.0000001Z",
        "2024-01-01T12:00:00+01:99",
        # Right shape, impossible value.
        "2024-13-01T00:00:00Z",
        "2023-02-29T00:00:00Z",
        "2024-01-01T24:00:00Z",
        "2024-01-01T00:00:00+24:00",
        # Stray characters.
        " 2024-01-01T00:00:00Z",
        "2024-01-01T00:00:00Z\n",
        "2024-01-01T00:00:00z",
        "2024-01-01T00:00:00+00:00Z",
    ],
)
def test_non_iso_input_is_rejected(argument: str, value: str) -> None:
    with pytest.raises(WindowError) as raised:
        parse_with(argument, value)

    assert str(raised.value).startswith(f"{argument} {value!r} is not a valid ISO-8601 date-time")


@pytest.mark.parametrize(
    ("argument", "value"),
    [("--start", "0001-01-01T00:00:00+01:00"), ("--end", "9999-12-31T23:00:00-02:00")],
)
def test_instant_unrepresentable_in_utc_is_rejected(argument: str, value: str) -> None:
    with pytest.raises(WindowError) as raised:
        parse_with(argument, value)

    assert str(raised.value).startswith(f"{argument} {value!r} is out of the supported range")


@pytest.mark.parametrize(
    ("start", "end"),
    [
        (START, START),
        (END, START),
        # The same instant written with two offsets.
        ("2024-01-01T01:00:00+01:00", START),
        # Later as an instant, although the text sorts before the end.
        ("2024-01-01T00:00:00-01:00", "2024-01-01T00:30:00Z"),
    ],
    ids=["equal", "reversed", "equal-across-offsets", "reversed-across-offsets"],
)
def test_start_not_before_end_is_rejected_naming_both_arguments(start: str, end: str) -> None:
    with pytest.raises(WindowError, match=r"^--start must be earlier than --end"):
        parse_window(start, end)


def test_order_is_judged_on_instants_not_on_text() -> None:
    window = parse_window("2024-01-01T01:00:00+01:00", "2024-01-01T00:30:00Z")

    assert window.end - window.start == timedelta(minutes=30)


def test_window_is_half_open() -> None:
    window = parse_window(START, END)
    tick = timedelta(microseconds=1)

    assert window.start in window
    assert window.end - tick in window
    assert window.end not in window
    assert window.start - tick not in window


def test_membership_compares_instants_whatever_their_offset() -> None:
    window = parse_window(START, END)
    plus_one = timezone(timedelta(hours=1))

    assert datetime(2024, 1, 1, 1, tzinfo=plus_one) in window
    assert datetime(2024, 1, 2, 1, tzinfo=plus_one) not in window


def test_membership_of_a_naive_datetime_is_an_error() -> None:
    window = parse_window(START, END)

    with pytest.raises(TypeError):
        _ = window.start.replace(tzinfo=None) in window


def test_direct_construction_converts_to_utc() -> None:
    plus_two = timezone(timedelta(hours=2))

    window = TimeWindow(
        datetime(2024, 1, 1, 2, tzinfo=plus_two), datetime(2024, 1, 1, 3, tzinfo=plus_two)
    )

    assert window == parse_window(START, "2024-01-01T01:00:00Z")
    assert window.start.tzinfo is UTC
    assert window.end.tzinfo is UTC


@pytest.mark.parametrize("argument", ARGUMENTS)
def test_direct_construction_rejects_a_naive_bound(argument: str) -> None:
    start = datetime(2024, 1, 1, tzinfo=UTC)
    end = datetime(2024, 1, 2, tzinfo=UTC)
    if argument == "--start":
        start = start.replace(tzinfo=None)
    else:
        end = end.replace(tzinfo=None)

    with pytest.raises(WindowError, match=f"^{argument} .* has no UTC offset"):
        TimeWindow(start, end)


def test_direct_construction_rejects_an_empty_window() -> None:
    instant = datetime(2024, 1, 1, tzinfo=UTC)

    with pytest.raises(WindowError, match="--start must be earlier than --end"):
        TimeWindow(instant, instant)


def test_window_is_immutable() -> None:
    window = parse_window(START, END)

    with pytest.raises(FrozenInstanceError):
        window.end = window.start  # type: ignore[misc]  # the assignment under test
