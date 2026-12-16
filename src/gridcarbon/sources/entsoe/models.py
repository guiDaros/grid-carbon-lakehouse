"""Pydantic models of an ENTSO-E series header and a point value (specs/003, T5b).

Pure. `D-n` refers to `specs/003-entsoe-ingestion/requirements.md`. The raw header is a mapping
of element text read by the parser (`parser.py`), keyed by the names below, `None` for a missing
element. One model per dataset says what a usable header is (D-21, D-33):

- `A65` (load): an out-domain naming the zone, and a unit.
- `A75` (generation): a production type, a unit, and exactly one domain naming the zone: the
  in domain means `generation`, the out domain `consumption` (pumped storage, batteries). Both or
  neither is invalid.
- `A44` (price): an in domain and an out domain, both naming the zone, a currency and a price
  unit. A `classificationSequence` position is optional: absent for FR and ES, 1 or 2 for DE-LU.

Pydantic errors quote the input they reject, and the input is a response body. So callers keep
only `failure_detail`: field names and error types, never values.
"""

import math
import re
from typing import Annotated, Final, Literal

from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    StringConstraints,
    ValidationError,
    ValidationInfo,
    field_validator,
    model_validator,
)

Direction = Literal["generation", "consumption"]

# What the recorder saw: plain decimals (`1234`, `-12.5`). Anything else, `nan`, `inf`, an empty
# text or a text with a thousands separator, is not a value.
_DECIMAL: Final = re.compile(r"[+-]?[0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?")

_Text = Annotated[str, StringConstraints(min_length=1)]


def _number(value: object) -> float:
    if not isinstance(value, str) or _DECIMAL.fullmatch(value.strip()) is None:
        raise ValueError("not a decimal number")
    number = float(value)
    if not math.isfinite(number):
        raise ValueError("not finite")
    return number


class PointValue(BaseModel):
    """The text of `quantity` or `price.amount`. A negative price is valid (AC-17)."""

    model_config = ConfigDict(frozen=True)

    value: Annotated[float, BeforeValidator(_number)]


def failure_detail(error: ValidationError) -> str:
    """Field names and error types, sorted, without the input (pydantic quotes it)."""
    parts = {
        f"{'.'.join(str(part) for part in item['loc'])}:{item['type']}"
        for item in error.errors(include_input=False, include_url=False, include_context=False)
    }
    return ",".join(sorted(parts))


class _Header(BaseModel):
    """Common to the three headers: every domain given must be the requested zone's code."""

    model_config = ConfigDict(frozen=True)

    in_domain: str | None = None
    out_domain: str | None = None

    @field_validator("in_domain", "out_domain")
    @classmethod
    def _is_the_zone(cls, value: str | None, info: ValidationInfo) -> str | None:
        eic = info.context["eic"] if info.context else None
        if value is not None and value != eic:
            raise ValueError("domain is not the requested zone")
        return value

    # What silver stores besides the zone; "" where the dataset has no such column.
    @property
    def psr_type(self) -> str:
        return ""

    @property
    def direction(self) -> str:
        return ""

    @property
    def sequence(self) -> str:
        return ""

    @property
    def units(self) -> str:
        raise NotImplementedError


class LoadHeader(_Header):
    out_domain: _Text
    quantity_unit: _Text

    @property
    def units(self) -> str:
        return self.quantity_unit


class GenerationHeader(_Header):
    psr_type_code: _Text
    quantity_unit: _Text

    @model_validator(mode="after")
    def _one_domain(self) -> "GenerationHeader":
        if (self.in_domain is None) == (self.out_domain is None):
            raise ValueError("exactly one of the in and out domains is required")
        return self

    @property
    def psr_type(self) -> str:
        return self.psr_type_code

    @property
    def direction(self) -> Direction:
        return "generation" if self.in_domain is not None else "consumption"

    @property
    def units(self) -> str:
        return self.quantity_unit


class PriceHeader(_Header):
    in_domain: _Text
    out_domain: _Text
    currency: _Text
    price_unit: _Text
    sequence_position: str | None = None

    @property
    def sequence(self) -> str:
        return self.sequence_position or ""

    @property
    def units(self) -> str:
        return f"{self.currency}/{self.price_unit}"


Header = LoadHeader | GenerationHeader | PriceHeader
