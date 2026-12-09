"""Pydantic envelope of an EIA data response (specs/002, design.md "Data contracts").

Only the envelope is here (T5b); row models per route come with the parser (T6a). `D-n` refers
to `specs/002-eia-ingestion/requirements.md`.

Pydantic errors quote the input they reject, and the input is an EIA response body. So
`parse_envelope` never lets one escape: it raises `EnvelopeError`, which holds only the class
name of the failure.
"""

from typing import Annotated, Any

from pydantic import BaseModel, BeforeValidator, ValidationError, model_validator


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
    """`response` of the envelope. Unknown fields are ignored; rows are validated by T6a."""

    total: Annotated[int, BeforeValidator(_count)]
    # Rows stay untyped here: their model depends on the route (T6a).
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
