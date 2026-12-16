"""Hand-written ENTSO-E documents and the sanitized fixtures, for the parser tests (specs/003).

Hand-written XML proves our code only; the shapes it copies were observed in the sanitized
fixtures (`docs/sources.md`, "ENTSO-E recorder run"). CI has no raw folder: nothing here reads
`tests/fixtures/entsoe-raw/`.
"""

import json
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

from gridcarbon.sources.entsoe.config import (
    ACTUAL_LOAD,
    DATASETS,
    DAY_AHEAD_PRICE,
    GENERATION_BY_TYPE,
    ZONES,
    Dataset,
    Zone,
)

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "entsoe"
BY_NAME = {dataset.name: dataset for dataset in DATASETS}
ZONE_BY_NAME = {zone.name: zone for zone in ZONES}
DE_LU = ZONE_BY_NAME["DE-LU"]
LOAD = BY_NAME[ACTUAL_LOAD]
GENERATION = BY_NAME[GENERATION_BY_TYPE]
PRICE = BY_NAME[DAY_AHEAD_PRICE]

START = "2026-12-15T00:00Z"
END_FOUR = "2026-12-15T01:00Z"  # four PT15M intervals after START
END_EIGHT = "2026-12-15T02:00Z"


@dataclass(frozen=True)
class Recorded:
    """One recorded case: its body bytes and the request it came from."""

    case: str
    expect: str
    dataset: Dataset
    zone: Zone
    params: dict[str, str]
    body: bytes


def recorded(case: str) -> Recorded:
    meta = json.loads((FIXTURES / f"{case}.meta.json").read_bytes())
    return Recorded(
        case,
        meta["expect"],
        BY_NAME[meta["dataset"]],
        # The deliberate bad request names no real zone; DE-LU stands in so it can be parsed.
        ZONE_BY_NAME.get(meta["zone"], DE_LU),
        {key: value for key, value in meta["params"]},
        (FIXTURES / f"{case}.xml").read_bytes(),
    )


def data_cases() -> list[str]:
    """Every recorded case that must hold data, sorted."""
    return sorted(
        path.name.removesuffix(".meta.json")
        for path in FIXTURES.glob("*.meta.json")
        if json.loads(path.read_bytes())["expect"] == "data"
    )


def point(position: int | str | None, value: str | None = "1.5", element: str = "quantity") -> str:
    pos = "" if position is None else f"<position>{position}</position>"
    val = "" if value is None else f"<{element}>{value}</{element}>"
    return f"<Point>{pos}{val}</Point>"


def period(
    start: str = START,
    end: str | None = END_FOUR,
    resolution: str | None = "PT15M",
    points: Sequence[str] = (),
    *,
    interval: bool = True,
) -> str:
    inner = ""
    if interval:
        s = "" if start is None else f"<start>{start}</start>"
        e = "" if end is None else f"<end>{end}</end>"
        inner += f"<timeInterval>{s}{e}</timeInterval>"
    if resolution is not None:
        inner += f"<resolution>{resolution}</resolution>"
    return f"<Period>{inner}{''.join(points)}</Period>"


def load_series(
    periods: Sequence[str], curve: str | None = "A03", *, unit: str | None = "MAW", eic: str = ""
) -> str:
    eic = eic or DE_LU.eic
    unit_xml = (
        "" if unit is None else f"<quantity_Measure_Unit.name>{unit}</quantity_Measure_Unit.name>"
    )
    curve_xml = "" if curve is None else f"<curveType>{curve}</curveType>"
    return (
        "<TimeSeries><mRID>1</mRID>"
        f'<outBiddingZone_Domain.mRID codingScheme="A01">{eic}</outBiddingZone_Domain.mRID>'
        f"{unit_xml}{curve_xml}{''.join(periods)}</TimeSeries>"
    )


def generation_series(
    periods: Sequence[str],
    *,
    psr: str | None = "B10",
    direction: str | None = "in",
    curve: str = "A03",
    eic: str = "",
    unit: str | None = "MAW",
) -> str:
    """`direction` `in`, `out`, `both` or None (neither domain)."""
    eic = eic or DE_LU.eic
    domains = ""
    if direction in ("in", "both"):
        domains += (
            f'<inBiddingZone_Domain.mRID codingScheme="A01">{eic}</inBiddingZone_Domain.mRID>'
        )
    if direction in ("out", "both"):
        domains += (
            f'<outBiddingZone_Domain.mRID codingScheme="A01">{eic}</outBiddingZone_Domain.mRID>'
        )
    psr_xml = "" if psr is None else f"<MktPSRType><psrType>{psr}</psrType></MktPSRType>"
    unit_xml = (
        "" if unit is None else f"<quantity_Measure_Unit.name>{unit}</quantity_Measure_Unit.name>"
    )
    return (
        f"<TimeSeries><mRID>1</mRID>{domains}{unit_xml}<curveType>{curve}</curveType>"
        f"{psr_xml}{''.join(periods)}</TimeSeries>"
    )


def price_series(
    periods: Sequence[str],
    *,
    sequence: str | None = None,
    curve: str = "A03",
    currency: str | None = "EUR",
    eic: str = "",
) -> str:
    eic = eic or DE_LU.eic
    seq = (
        ""
        if sequence is None
        else "<classificationSequence_AttributeInstanceComponent.position>"
        f"{sequence}</classificationSequence_AttributeInstanceComponent.position>"
    )
    cur = "" if currency is None else f"<currency_Unit.name>{currency}</currency_Unit.name>"
    return (
        "<TimeSeries><mRID>1</mRID><auction.type>A01</auction.type>"
        f'<in_Domain.mRID codingScheme="A01">{eic}</in_Domain.mRID>'
        f'<out_Domain.mRID codingScheme="A01">{eic}</out_Domain.mRID>'
        f"{cur}<price_Measure_Unit.name>MWH</price_Measure_Unit.name>{seq}"
        f"<curveType>{curve}</curveType>{''.join(periods)}</TimeSeries>"
    )


def document(*series: str, root: str = "GL_MarketDocument") -> bytes:
    return (
        f'<?xml version="1.0" encoding="UTF-8"?><{root} xmlns="urn:test:1:0">'
        f"<mRID>x</mRID>{''.join(series)}</{root}>"
    ).encode()
