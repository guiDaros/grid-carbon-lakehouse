"""The gold seeds against the tables of specs/005-gold/design.md (FR-1, FR-2; AC-1)."""

import csv
from pathlib import Path

SEEDS = Path(__file__).resolve().parents[2] / "dbt" / "seeds"

# energy_source: factor, renewable, EIA codes, ENTSO-E codes (design.md, "Emission factors").
DESIGN: dict[str, tuple[int | None, bool, str, str]] = {
    "coal": (820, False, "COL", "B02 B05"),
    "gas": (490, False, "NG", "B04"),
    "biomass": (230, True, "", "B01"),
    "geothermal": (38, True, "GEO", "B09"),
    "hydro": (24, True, "WAT", "B11 B12"),
    "nuclear": (12, False, "NUC", "B14"),
    "solar": (48, True, "SUN SNB", "B16"),
    "wind_onshore": (11, True, "WND WNB", "B19"),
    "wind_offshore": (12, True, "", "B18"),
    "marine": (17, True, "", "B13"),
    "oil": (840, False, "OIL", "B06"),
    "coal_derived_gas": (None, False, "", "B03"),
    "oil_shale": (None, False, "", "B07"),
    "peat": (None, False, "", "B08"),
    "waste": (None, False, "", "B17"),
    "other_renewable": (None, True, "", "B15"),
    "other": (None, False, "OTH", "B20"),
    "unknown": (None, False, "UNK", ""),
    "storage": (None, False, "BAT PS UES OES", "B10 B25"),
}


def _rows(name: str) -> list[dict[str, str]]:
    with (SEEDS / f"{name}.csv").open(encoding="utf-8", newline="") as file:
        return list(csv.DictReader(file))


def test_every_factor_is_the_designed_one_and_names_its_source() -> None:
    rows = {row["energy_source"]: row for row in _rows("energy_sources")}
    assert rows.keys() == DESIGN.keys()
    for name, (factor, renewable, _, _) in DESIGN.items():
        row = rows[name]
        assert row["factor_g_per_kwh"] == ("" if factor is None else str(factor)), name
        assert row["is_renewable"] == str(renewable).lower(), name
        assert row["is_storage"] == str(name == "storage").lower(), name
        reference = [
            row[f"factor_{part}"] for part in ("source", "table", "row", "statistic", "page")
        ]
        if factor is None:
            assert reference == [""] * 5, name
        else:
            assert all(reference), name

    oil = rows.pop("oil")
    assert (oil["factor_source"], oil["factor_table"], oil["factor_page"]) == (
        "IPCC SRREN Annex II",
        "A.II.4",
        "982",
    )
    for row in rows.values():
        if row["factor_g_per_kwh"]:
            assert (row["factor_source"], row["factor_table"], row["factor_page"]) == (
                "IPCC AR5 WG3 Annex III",
                "A.III.2",
                "1335",
            )


def test_every_code_of_both_sources_is_mapped_once_and_as_designed() -> None:
    rows = _rows("source_codes")
    mapped = {(row["source_system"], row["code"]): row["energy_source"] for row in rows}
    assert len(mapped) == len(rows)
    expected = {
        (system, code): name
        for name, (_, _, eia, entsoe) in DESIGN.items()
        for system, codes in (("eia", eia), ("entsoe", entsoe))
        for code in codes.split()
    }
    assert mapped == expected
    assert sum(system == "eia" for system, _ in mapped) == 16
    assert sum(system == "entsoe" for system, _ in mapped) == 21


def test_the_zones_and_their_price_sequence() -> None:
    zones = {
        row["zone"]: (row["region"], row["source_system"], row["price_sequence"])
        for row in _rows("zones")
    }
    assert zones == {
        "CISO": ("US", "eia", ""),
        "ERCO": ("US", "eia", ""),
        "DE-LU": ("EU", "entsoe", "1"),
        "FR": ("EU", "entsoe", ""),
        "ES": ("EU", "entsoe", ""),
    }
