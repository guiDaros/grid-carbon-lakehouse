"""ENTSO-E header and value models (specs/003, T5b): what is a usable header, what is a value."""

import pytest
from pydantic import ValidationError

from gridcarbon.sources.entsoe.config import RESOLUTIONS
from gridcarbon.sources.entsoe.models import (
    GenerationHeader,
    LoadHeader,
    PointValue,
    PriceHeader,
    failure_detail,
)

EIC = "10Y1001A1001A82H"
CONTEXT = {"eic": EIC}


@pytest.mark.parametrize(
    ("text", "value"),
    [("1", 1.0), ("-12.5", -12.5), ("0", 0.0), ("+3", 3.0), (" 7.25 ", 7.25), ("1e3", 1000.0)],
)
def test_decimal_texts_are_values(text: str, value: float) -> None:
    assert PointValue.model_validate({"value": text}).value == value


@pytest.mark.parametrize(
    "text", [None, "", " ", "nan", "NaN", "inf", "-Infinity", "1e999", "1,5", "x"]
)
def test_everything_else_is_not_a_value(text: str | None) -> None:
    with pytest.raises(ValidationError):
        PointValue.model_validate({"value": text})


def test_failure_detail_holds_field_names_and_error_types_only() -> None:
    with pytest.raises(ValidationError) as caught:
        PointValue.model_validate({"value": "SECRET"})

    assert failure_detail(caught.value) == "value:value_error"


def test_generation_direction_follows_the_domain() -> None:
    raw = {"psr_type_code": "B10", "quantity_unit": "MAW"}

    generation = GenerationHeader.model_validate({**raw, "in_domain": EIC}, context=CONTEXT)
    consumption = GenerationHeader.model_validate({**raw, "out_domain": EIC}, context=CONTEXT)

    assert (generation.direction, consumption.direction) == ("generation", "consumption")
    assert (generation.psr_type, generation.sequence, generation.units) == ("B10", "", "MAW")


def test_price_units_join_currency_and_price_unit_and_sequence_is_optional() -> None:
    raw = {"in_domain": EIC, "out_domain": EIC, "currency": "EUR", "price_unit": "MWH"}

    plain = PriceHeader.model_validate(raw, context=CONTEXT)
    sequenced = PriceHeader.model_validate({**raw, "sequence_position": "2"}, context=CONTEXT)

    assert (plain.units, plain.sequence, sequenced.sequence) == ("EUR/MWH", "", "2")
    assert (plain.psr_type, plain.direction) == ("", "")


def test_a_domain_other_than_the_requested_zone_is_invalid() -> None:
    with pytest.raises(ValidationError):
        LoadHeader.model_validate(
            {"out_domain": "10YFR-RTE------C", "quantity_unit": "MAW"}, context=CONTEXT
        )


def test_a_header_needs_the_zone_context() -> None:
    with pytest.raises(ValidationError):
        LoadHeader.model_validate({"out_domain": EIC, "quantity_unit": "MAW"})


def test_resolutions_are_the_three_the_design_names() -> None:
    assert {name: step.total_seconds() for name, step in RESOLUTIONS.items()} == {
        "PT15M": 900.0,
        "PT30M": 1800.0,
        "PT60M": 3600.0,
    }
