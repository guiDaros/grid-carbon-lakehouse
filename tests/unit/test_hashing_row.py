"""`row_value_hash`, the change detector of a row with several values (specs/004, D-11)."""

import hashlib

import pytest

from gridcarbon.hashing import row_value_hash


def test_it_covers_the_canonical_json_of_values_and_units() -> None:
    expected = hashlib.sha256(b'[[1.0,0.0],["\\u00b0C","m/s"]]').hexdigest()

    assert row_value_hash([1, -0.0], ["°C", "m/s"]) == expected


@pytest.mark.parametrize(
    ("values", "units"), [([2.0, 0.0], ["°C", "m/s"]), ([1.0, 0.0], ["°C", "km/h"])]
)
def test_a_change_of_any_value_or_unit_changes_it(values: list[float], units: list[str]) -> None:
    assert row_value_hash(values, units) != row_value_hash([1.0, 0.0], ["°C", "m/s"])


@pytest.mark.parametrize(("values", "units"), [([1.0], []), ([float("nan")], ["%"])])
def test_bad_input_is_refused(values: list[float], units: list[str]) -> None:
    with pytest.raises(ValueError):
        row_value_hash(values, units)
