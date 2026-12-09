"""EIA row models (specs/002, T6a; design.md "Data contracts", "Pydantic input", D-30)."""

import json
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from gridcarbon.sources.eia.models import (
    ROW_MODELS,
    FuelTypeRow,
    InterchangeRow,
    RegionRow,
    Row,
    parse_envelope,
)

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "eia"

REGION: dict[str, Any] = {
    "period": "2025-01-15T19",
    "respondent": "CISO",
    "respondent-name": "California Independent System Operator",
    "type": "NG",
    "type-name": "Net generation",
    "value": "25278",
    "value-units": "megawatthours",
}
FUEL: dict[str, Any] = {
    "period": "2025-01-15T19",
    "respondent": "ERCO",
    "fueltype": "WND",
    "type-name": "Wind",
    "value": "-1",
    "value-units": "megawatthours",
}
INTERCHANGE: dict[str, Any] = {
    "period": "2025-01-15T19",
    "fromba": "CISO",
    "toba": "AZPS",
    "toba-name": "Arizona Public Service Company",
    "value": "-593",
    "value-units": "megawatthours",
}


def without(row: dict[str, Any], key: str) -> dict[str, Any]:
    return {name: value for name, value in row.items() if name != key}


def test_each_route_has_a_model() -> None:
    expected: dict[str, type[Row]] = {
        "region-data": RegionRow,
        "fuel-type-data": FuelTypeRow,
        "interchange-data": InterchangeRow,
    }
    assert dict(ROW_MODELS) == expected


def test_valid_rows_are_typed_and_unknown_fields_are_ignored() -> None:
    region = RegionRow.model_validate(REGION)
    assert (region.period, region.respondent, region.type) == ("2025-01-15T19", "CISO", "NG")
    assert (region.value, region.units) == (25278.0, "megawatthours")
    assert not hasattr(region, "respondent-name")
    assert FuelTypeRow.model_validate(FUEL).fueltype == "WND"
    assert FuelTypeRow.model_validate(FUEL).value == -1.0
    interchange = InterchangeRow.model_validate(INTERCHANGE)
    assert (interchange.fromba, interchange.toba, interchange.value) == ("CISO", "AZPS", -593.0)


@pytest.mark.parametrize("series_type", ["D", "NG", "DF"])
def test_region_types(series_type: str) -> None:
    assert RegionRow.model_validate({**REGION, "type": series_type}).type == series_type


def test_an_unknown_region_type_is_invalid() -> None:
    for series_type in ("TI", "ng", ""):
        with pytest.raises(ValidationError):
            RegionRow.model_validate({**REGION, "type": series_type})


@pytest.mark.parametrize(
    ("raw", "expected"),
    [("25278", 25278.0), ("-1", -1.0), ("0", 0.0), ("12.5", 12.5), ("1e3", 1000.0), (None, None)],
)
def test_value_is_a_numeric_string_or_null(raw: str | None, expected: float | None) -> None:
    assert RegionRow.model_validate({**REGION, "value": raw}).value == expected


def test_negative_zero_is_stored_as_zero() -> None:
    value = RegionRow.model_validate({**REGION, "value": "-0"}).value
    assert value == 0.0
    assert str(value) == "0.0"


@pytest.mark.parametrize(
    "raw",
    ["", " ", "abc", "NaN", "nan", "inf", "-Infinity", "1e999", " 12", "12 ", "1_000", "0x10", "."],
    ids=repr,
)
def test_other_value_strings_are_invalid(raw: str) -> None:
    with pytest.raises(ValidationError):
        RegionRow.model_validate({**REGION, "value": raw})


@pytest.mark.parametrize(
    "raw",
    [12, 12.5, True, [], {}, chr(0x661) + chr(0x662)],  # JSON numbers, bool, non-ASCII digits
    ids=repr,
)
def test_values_that_are_not_ascii_numeric_strings_are_invalid(raw: object) -> None:
    with pytest.raises(ValidationError):
        RegionRow.model_validate({**REGION, "value": raw})


def test_a_missing_value_key_is_invalid_and_an_explicit_null_is_valid() -> None:
    with pytest.raises(ValidationError):
        RegionRow.model_validate(without(REGION, "value"))
    assert RegionRow.model_validate({**REGION, "value": None}).value is None


def test_units_may_be_null_but_not_missing() -> None:
    assert RegionRow.model_validate({**REGION, "value-units": None}).units is None
    with pytest.raises(ValidationError):
        RegionRow.model_validate(without(REGION, "value-units"))
    with pytest.raises(ValidationError):
        RegionRow.model_validate({**REGION, "value-units": 5})


def test_units_are_read_from_value_units_only() -> None:
    row = without(REGION, "value-units")
    with pytest.raises(ValidationError):
        RegionRow.model_validate({**row, "units": "megawatthours"})


@pytest.mark.parametrize(
    "period",
    ["2025-01-15T19", "2024-02-29T00", "2025-12-31T23"],
)
def test_valid_period_labels_are_kept_as_labels(period: str) -> None:
    assert RegionRow.model_validate({**REGION, "period": period}).period == period


@pytest.mark.parametrize(
    "period",
    [
        "",
        "2025-01-15",
        "2025-01-15T9",
        "2025-1-15T19",
        "2025-01-15T24",
        "2025-02-30T10",
        "2023-02-29T10",
        "2025-01-15 19",
        "2025-01-15T19:00",
        "2025-01-15T19Z",
        "20250115T19",
        None,
        2025,
    ],
)
def test_invalid_period_labels(period: object) -> None:
    with pytest.raises(ValidationError):
        RegionRow.model_validate({**REGION, "period": period})


@pytest.mark.parametrize(
    ("model", "row", "field"),
    [
        (RegionRow, REGION, "respondent"),
        (RegionRow, REGION, "type"),
        (FuelTypeRow, FUEL, "respondent"),
        (FuelTypeRow, FUEL, "fueltype"),
        (InterchangeRow, INTERCHANGE, "fromba"),
        (InterchangeRow, INTERCHANGE, "toba"),
    ],
)
def test_facet_fields_are_required_non_empty_strings(
    model: Any,  # noqa: ANN401  # parametrised over the three row models
    row: dict[str, Any],
    field: str,
) -> None:
    for bad in (None, "", 7):
        with pytest.raises(ValidationError):
            model.model_validate({**row, field: bad})
    with pytest.raises(ValidationError):
        model.model_validate(without(row, field))


@pytest.mark.parametrize(
    ("model", "row", "field"),
    [
        (RegionRow, REGION, "respondent"),
        (FuelTypeRow, FUEL, "respondent"),
        (InterchangeRow, INTERCHANGE, "fromba"),
    ],
)
def test_the_respondent_must_be_a_configured_one(
    model: Any,  # noqa: ANN401  # parametrised over the three row models
    row: dict[str, Any],
    field: str,
) -> None:
    for respondent in ("CISO", "ERCO"):
        assert getattr(model.model_validate({**row, field: respondent}), field) == respondent
    for other in ("PJM", "ciso", "CISO "):
        with pytest.raises(ValidationError):
            model.model_validate({**row, field: other})


def test_toba_is_not_restricted_to_the_configured_respondents() -> None:
    assert InterchangeRow.model_validate({**INTERCHANGE, "toba": "PJM"}).toba == "PJM"


def test_rows_are_immutable() -> None:
    row = RegionRow.model_validate(REGION)
    with pytest.raises(ValidationError):
        row.value = 1.0


@pytest.mark.parametrize(
    "name",
    [
        "region_data_realised_p1",
        "region_data_forecast_p1",
        "fuel_type_data_p1",
        "interchange_data_p1",
        "fuel_type_data_paged_p1",
        "fuel_type_data_paged_p6",
        "interchange_data_paged_p1",
        "interchange_data_paged_p4",
    ],
)
def test_every_recorded_row_validates(name: str) -> None:
    params = json.loads((FIXTURES / f"{name}.params.json").read_bytes())
    model = ROW_MODELS[params["route"]]
    rows = parse_envelope((FIXTURES / f"{name}.json").read_bytes()).response.data
    assert rows
    for row in rows:
        model.model_validate(row)
