"""Pydantic envelope and row models of an EIA data response (specs/002, design.md "Data contracts").

The envelope is T5b, the row models T6a. `D-n` refers to
`specs/002-eia-ingestion/requirements.md`.

Pydantic errors quote the input they reject, and the input is an EIA response body. So
`parse_envelope` never lets one escape: it raises `EnvelopeError`, which holds only the class
name of the failure. A row model's `ValidationError` quotes the input value too: the code that
validates rows (the T6b parser) must keep only the failing field names and error types.
"""

import math
import re
from collections.abc import Mapping
from datetime import datetime
from types import MappingProxyType
from typing import Annotated, Any, Final, Literal

from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    StringConstraints,
    ValidationError,
    field_validator,
    model_validator,
)

from gridcarbon.sources.eia.config import (
    FUEL_TYPE_DATA,
    INTERCHANGE_DATA,
    LABEL_FORMAT,
    REGION_DATA,
    RESPONDENTS,
)


class EnvelopeError(Exception):
    """A response body is not a valid envelope. Holds no body and no input value."""

    def __init__(self, error_type: str) -> None:
        super().__init__(f"invalid response envelope ({error_type})")
        self.error_type = error_type


def _count(value: object) -> int:
    """`total` is a JSON string on the real API (`docs/sources.md`); an integer is accepted too."""
    if isinstance(value, int) and not isinstance(value, bool):
        count = value
    elif isinstance(value, str) and value.isascii() and value.isdecimal():
        count = int(value)
    else:
        raise ValueError("total is not a count")
    if count < 0:
        raise ValueError("total is negative")
    return count


class Response(BaseModel):
    """`response` of the envelope. Unknown fields are ignored; rows go through `ROW_MODELS`."""

    total: Annotated[int, BeforeValidator(_count)]
    # Rows stay untyped here: their model depends on the route (`ROW_MODELS`).
    data: list[dict[str, object]]


class Envelope(BaseModel):
    """A response body: a `response` object and no top-level `error` (D-30).

    The top-level `warnings` entry is ignored on purpose: EIA sends "incomplete return" on
    every paged response, the last page included (`docs/sources.md`). Completeness is decided
    by comparing the row count with `total`.
    """

    response: Response

    @model_validator(mode="before")
    @classmethod
    def _no_error(cls, value: Any) -> Any:  # noqa: ANN401  # pydantic passes raw input here
        if isinstance(value, dict) and "error" in value:
            raise ValueError("the response reports an error")
        return value


def parse_envelope(body: bytes) -> Envelope:
    """Decode `body` as strict UTF-8 JSON and validate it. Raises `EnvelopeError`."""
    try:
        return Envelope.model_validate_json(body.decode("utf-8"))
    except (UnicodeDecodeError, ValidationError) as error:
        error_type = type(error).__name__
    # Outside the `except` block: nothing quoting the body is chained to the error.
    raise EnvelopeError(error_type)


_LABEL: Final = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}", re.ASCII)
_NUMBER: Final = re.compile(r"-?\d+(\.\d+)?([eE][+-]?\d+)?", re.ASCII)


def _label(value: object) -> str:
    """The raw EIA `period`: `YYYY-MM-DDTHH`, a real date and hour. Kept as the label (D-28)."""
    if not isinstance(value, str) or _LABEL.fullmatch(value) is None:
        raise ValueError("period is not a YYYY-MM-DDTHH label")
    try:
        datetime.strptime(value, LABEL_FORMAT)  # noqa: DTZ007  # only checks the date and hour
    except ValueError:
        raise ValueError("period is not a valid date and hour") from None
    return value


def _number(value: object) -> float | None:
    """A numeric string or an explicit null (D-30). Non-finite numbers are rejected.

    `-0` becomes `0.0`, so that the stored value and `value_hash` agree. JSON numbers are
    rejected: the API sends strings (`docs/sources.md`), anything else is unexpected.
    """
    if value is None:
        return None
    if not isinstance(value, str) or _NUMBER.fullmatch(value) is None:
        raise ValueError("value is not a number")
    number = float(value)
    if not math.isfinite(number):
        raise ValueError("value is not finite")
    return 0.0 if number == 0.0 else number


Label = Annotated[str, BeforeValidator(_label)]
Number = Annotated[float | None, BeforeValidator(_number)]
Facet = Annotated[str, StringConstraints(min_length=1)]


class Row(BaseModel):
    """Fields shared by the three routes. Unknown fields (the `*-name` columns) are ignored.

    Every field is required: a missing `value` or `value-units` key is invalid, an explicit
    null is valid (D-30). Strict mode: no coercion between types.
    """

    model_config = ConfigDict(frozen=True, strict=True)

    period: Label
    value: Number
    units: Annotated[str | None, Field(alias="value-units")]


def _configured(value: str) -> str:
    if value not in RESPONDENTS:
        raise ValueError("not a configured respondent")
    return value


class RegionRow(Row):
    """`region-data`: key (respondent, type, period). `DF` is the forecast (D-4, D-16)."""

    respondent: Facet
    type: Literal["D", "NG", "DF"]

    _respondent = field_validator("respondent")(_configured)


class FuelTypeRow(Row):
    """`fuel-type-data`: key (respondent, fueltype, period)."""

    respondent: Facet
    fueltype: Facet

    _respondent = field_validator("respondent")(_configured)


class InterchangeRow(Row):
    """`interchange-data`: key (fromba, toba, period); `fromba` is a configured respondent."""

    fromba: Facet
    toba: Facet

    _fromba = field_validator("fromba")(_configured)


ROW_MODELS: Final[Mapping[str, type[Row]]] = MappingProxyType(
    {
        REGION_DATA: RegionRow,
        FUEL_TYPE_DATA: FuelTypeRow,
        INTERCHANGE_DATA: InterchangeRow,
    }
)
