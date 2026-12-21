"""Hashes of silver and quarantine records, shared by every source (specs/002, specs/003).

`value_hash` is the change detector of a silver row (`[value, units]`); `record_hash` is the
quarantine key part. The Delta and Arrow schemas live with the writers of each source.

Both hashes are SHA-256 over the UTF-8 bytes of a compact JSON text that is pure ASCII
(`ensure_ascii=True`), so the digest does not depend on platform, locale or Python build.
Floats are written by `float.__repr__`, the shortest text that reads back as the same
number. A change to either canonical form would make every stored hash differ: silver would
count every row as revised (design.md, trade-off "`value_hash` predicate").
"""

import hashlib
import json
import math
from collections.abc import Mapping, Sequence
from typing import Final

_SEPARATORS: Final = (",", ":")


def _digest(text: str) -> str:
    return hashlib.sha256(text.encode("ascii")).hexdigest()


def canonical_value_json(value: float | None, units: str | None) -> str:
    """The text `value_hash` covers: the compact JSON array `[value, units]`.

    `value` is a float (so `25278` is written `25278.0`) or `null`; `-0.0` is written `0.0`.
    Raises `ValueError` for a non-finite value, which silver never holds.
    """
    number = None if value is None else _number(value)
    return json.dumps([number, units], separators=_SEPARATORS, ensure_ascii=True, allow_nan=False)


def _number(value: float) -> float:
    """`value` as a finite float, with `-0.0` as `0.0`."""
    number = float(value)
    if not math.isfinite(number):
        raise ValueError("value must be finite")
    return 0.0 if number == 0.0 else number


def value_hash(value: float | None, units: str | None) -> str:
    """Change detector of a silver row (D-19): SHA-256 hex of `canonical_value_json`.

    It covers every non-key business column, `value` and `units`, and tells NULL from a
    number. Columns that follow from the key (EIA `is_forecast`) are left out.
    """
    return _digest(canonical_value_json(value, units))


def row_value_hash(values: Sequence[float], units: Sequence[str]) -> str:
    """`value_hash` of a row with several values (specs/004, D-11): a revision of any of them.

    SHA-256 hex of the compact JSON `[[value, ...], [unit, ...]]`, in the order given, with the
    numbers written as in `canonical_value_json`. Changing the order changes every hash.
    """
    if len(values) != len(units):
        raise ValueError("values and units must have the same length")
    numbers = [_number(value) for value in values]
    return _digest(
        json.dumps(
            [numbers, list(units)], separators=_SEPARATORS, ensure_ascii=True, allow_nan=False
        )
    )


def canonical_record_json(record: Mapping[str, object]) -> str:
    """A raw record as compact JSON with sorted keys, the quarantine `record` column.

    `NaN` and `Infinity` are written as Python does rather than refused: an invalid record
    must reach quarantine, not crash the run.
    """
    return json.dumps(record, sort_keys=True, separators=_SEPARATORS, ensure_ascii=True)


def record_hash(record: Mapping[str, object]) -> str:
    """Quarantine key part (with `route`): SHA-256 hex of `canonical_record_json`."""
    return _digest(canonical_record_json(record))
