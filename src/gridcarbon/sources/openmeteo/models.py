"""Pydantic models of an Open-Meteo response (specs/004, design.md "Parsing").

`D-n`, `FR-n` refer to `specs/004-openmeteo-ingestion/requirements.md`. Both models are strict:
a string or a boolean is never read as a number. Their `ValidationError` quotes the input, which
is a response body, so the parser keeps only field names and error types.
"""

from typing import Annotated, Any

from pydantic import BaseModel, ConfigDict, Field, model_validator

from gridcarbon.sources.openmeteo.config import VARIABLES

_RANGES = {variable.name: (variable.minimum, variable.maximum) for variable in VARIABLES}


class Envelope(BaseModel):
    """The parts of a response the parser reads; other fields are ignored (FR-9).

    `hourly` holds `time` and one array per variable; their items are checked per hour.
    """

    model_config = ConfigDict(strict=True, frozen=True)

    utc_offset_seconds: int
    hourly: dict[str, list[object]]
    hourly_units: dict[str, str]

    @model_validator(mode="before")
    @classmethod
    def _no_error(cls, value: Any) -> Any:  # noqa: ANN401  # pydantic passes raw input here
        if isinstance(value, dict) and "error" in value:
            raise ValueError("the response reports an error")
        return value


def _in_range(name: str) -> Any:  # noqa: ANN401  # the type pydantic gives `Field`
    minimum, maximum = _RANGES[name]
    return Field(ge=minimum, le=maximum, allow_inf_nan=False)


class HourValues(BaseModel):
    """The five values of one row, finite and in range (D-25). Fields in `VARIABLES` order."""

    model_config = ConfigDict(strict=True, frozen=True)

    temperature_2m: Annotated[float, _in_range("temperature_2m")]
    wind_speed_10m: Annotated[float, _in_range("wind_speed_10m")]
    wind_speed_100m: Annotated[float, _in_range("wind_speed_100m")]
    shortwave_radiation: Annotated[float, _in_range("shortwave_radiation")]
    cloud_cover: Annotated[float, _in_range("cloud_cover")]
