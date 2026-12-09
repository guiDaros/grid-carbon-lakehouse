"""`value_hash` and `record_hash` (specs/002, T6a; design.md "Data contracts", D-19).

Every digest below was computed outside the code under test, with `hashlib` over the text
shown next to it, and pasted here. A digest that changes on Windows or on Linux, or after a
refactor, fails these tests: a changed canonical form would mark every silver row as revised.
"""

import math
from typing import NamedTuple

import pytest

from gridcarbon.sources.eia.tables import (
    canonical_record_json,
    canonical_value_json,
    record_hash,
    value_hash,
)


class ValueCase(NamedTuple):
    value: float | None
    units: str | None
    text: str  # the canonical text that is hashed
    digest: str  # SHA-256 hex of `text`, as ASCII bytes


ZERO_DIGEST = "b56b6bb1bc2ff852fd5cebc9b60759183a09de0b40c960e85b2da9cabf5bb17d"

VALUE_CASES = [
    ValueCase(
        25278.0,
        "megawatthours",
        '[25278.0,"megawatthours"]',
        "d19570b138297883c388e406f0c24230d8a15f88dee6c967cbc4ba617e823cee",
    ),
    ValueCase(
        None,
        "megawatthours",
        '[null,"megawatthours"]',
        "768ace712dcd53a8603db2932e5e2cce9b0972dc07ece2e32e7ced5edad93278",
    ),
    ValueCase(
        25278.0,
        None,
        "[25278.0,null]",
        "afd7b0786f4941cc2c7445d80335e80cc50007a815df31fe714e6756ba0c1156",
    ),
    ValueCase(
        None,
        None,
        "[null,null]",
        "95cb9b4f84ceff132cc7a875d8c192bf4997016a939ee64141c1fd628c0e8738",
    ),
    ValueCase(0.0, "megawatthours", '[0.0,"megawatthours"]', ZERO_DIGEST),
    ValueCase(-0.0, "megawatthours", '[0.0,"megawatthours"]', ZERO_DIGEST),
    ValueCase(
        -1.0,
        "megawatthours",
        '[-1.0,"megawatthours"]',
        "0ea24447ae0bea3b9b76d4b6cc67cfe885041d7d3679db1497bef5a354fae416",
    ),
    ValueCase(
        0.1,
        "megawatthours",
        '[0.1,"megawatthours"]',
        "80cbb04061972d2102e6d7455b0145da781c6f5e79bc8f71c6209a84bd0463b2",
    ),
    ValueCase(
        1e16,
        "megawatthours",
        '[1e+16,"megawatthours"]',
        "6aa2c7cb28f4b3d2f7861471e00924841fc0ba037f178acbc533ca84f4593aaf",
    ),
    ValueCase(
        25278.5,
        "m\u00e9gawatt",
        r'[25278.5,"m\u00e9gawatt"]',
        "5bf99bc219773009273a08cea2bf698a9e6f542bb894bc377329146e0372f606",
    ),
]

RECORD = {
    "value-units": "megawatthours",
    "value": "25278",
    "type": "NG",
    "respondent": "CISO",
    "period": "2025-01-15T19",
}
RECORD_TEXT = (
    '{"period":"2025-01-15T19","respondent":"CISO","type":"NG","value":"25278",'
    '"value-units":"megawatthours"}'
)
RECORD_DIGEST = "66aaeb821eadce720abe075f14df12b91984edca19869de0fc22a41ad5fe2a74"


@pytest.mark.parametrize("case", VALUE_CASES, ids=lambda case: case.text)
def test_value_hash_has_a_fixed_canonical_text_and_digest(case: ValueCase) -> None:
    assert canonical_value_json(case.value, case.units) == case.text
    assert value_hash(case.value, case.units) == case.digest


def test_an_integer_value_hashes_like_the_same_float() -> None:
    assert value_hash(25278, "megawatthours") == VALUE_CASES[0].digest


def test_value_hash_tells_null_from_zero_and_from_empty_units() -> None:
    hashes = {
        value_hash(None, "megawatthours"),
        value_hash(0.0, "megawatthours"),
        value_hash(0.0, ""),
        value_hash(0.0, None),
    }
    assert len(hashes) == 4


def test_value_hash_changes_with_the_value_and_with_the_units() -> None:
    base = value_hash(1.0, "megawatthours")
    assert value_hash(1.5, "megawatthours") != base
    assert value_hash(1.0, "kilowatthours") != base


@pytest.mark.parametrize("value", [math.nan, math.inf, -math.inf])
def test_value_hash_refuses_a_non_finite_value(value: float) -> None:
    with pytest.raises(ValueError, match="finite"):
        value_hash(value, "megawatthours")


def test_record_hash_has_a_fixed_canonical_text_and_digest() -> None:
    assert canonical_record_json(RECORD) == RECORD_TEXT
    assert record_hash(RECORD) == RECORD_DIGEST


def test_record_hash_ignores_key_order_but_not_content() -> None:
    reordered = dict(reversed(list(RECORD.items())))
    assert record_hash(reordered) == RECORD_DIGEST
    assert record_hash({**RECORD, "value": "25279"}) != RECORD_DIGEST
    assert record_hash({**RECORD, "value": None}) != RECORD_DIGEST


def test_record_hash_escapes_non_ascii_and_keeps_nulls_and_numbers() -> None:
    record = {"c": [1, 2.5], "b": None, "a": "\u00e9"}
    assert canonical_record_json(record) == r'{"a":"\u00e9","b":null,"c":[1,2.5]}'
    digest = "f665acd33750a1de19fd8c4e9dbe91211cc67edd0bf9dea7946f8a38de51284c"
    assert record_hash(record) == digest


def test_record_hash_does_not_crash_on_a_non_finite_value_or_a_lone_surrogate() -> None:
    # An invalid record must reach quarantine, not stop the run.
    assert len(record_hash({"value": math.nan})) == 64
    assert canonical_record_json({"value": "\ud800"}) == r'{"value":"\ud800"}'
    assert len(record_hash({"value": "\ud800"})) == 64
