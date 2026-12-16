"""Parser of an ENTSO-E market document into silver rows and quarantine (specs/003, T5a, T5b).

Pure: the bytes of one bronze body in, values out; no I/O, no clock. `D-n`, `FR-n` refer to
`specs/003-entsoe-ingestion/requirements.md`; design.md "XML parsing" describes the rules.

Structure first (T5a, D-18, D-25), per `Period`. Any violation raises `ParseError` and the chunk
fails; nothing is quarantined:

- `timeInterval` start and end (UTC, `YYYY-MM-DDTHH:MMZ`), a `resolution` in `config.RESOLUTIONS`,
  and a length that is a whole number `n` of resolutions.
- Curve `A01`: exactly `n` points, positions 1 to `n` once each.
- Curve `A03`: position 1 present, every position in 1 to `n`, none repeated. A point lasts until
  the next published one, the last until the declared end and never beyond it (D-10, FR-8).
- Any other curve type, or a position that is missing or not an integer, fails the chunk.
- Interval start = `timeInterval.start + (position - 1) x resolution`, in UTC arithmetic: the
  document is UTC throughout, also on a clock-change day (D-32), so no time zone is involved.

Records second (T5b, D-21, FR-11, FR-12). A record is one published `Point`, counted in
`rows_read` before any expansion. A point is quarantined as `invalid_record` when its series
header is unusable (all points of that `TimeSeries`) or its value is missing or not finite; a
negative price is valid. The interval span of an invalid point yields no silver rows: the value
before it is not carried over it. Silver rows sharing a key (`config` dataset, D-33) and a
`value_hash` collapse; different hashes withhold that key from silver and quarantine every
published point behind it once, as `conflicting_duplicate`; the same points' other intervals stay.

An acknowledgement, a wrong root, a DOCTYPE, bad UTF-8 or malformed XML raises too: no-data
answers are recognised by `documents.classify` before this module is called (D-26).

`QuarantineRecord.record` is canonical JSON of the raw series header and the point (data, never
to be logged); `detail` holds field names and error types only.
"""

import hashlib
import re
import xml.etree.ElementTree as ET
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Final

from pydantic import ValidationError

from gridcarbon.hashing import canonical_record_json, record_hash, value_hash
from gridcarbon.quarantine import QuarantineRecord, Reason
from gridcarbon.sources.entsoe.config import (
    ACTUAL_LOAD,
    DAY_AHEAD_PRICE,
    GENERATION_BY_TYPE,
    RESOLUTIONS,
    Dataset,
    Zone,
)
from gridcarbon.sources.entsoe.documents import DocumentError, local_name, parse_root
from gridcarbon.sources.entsoe.models import (
    GenerationHeader,
    Header,
    LoadHeader,
    PointValue,
    PriceHeader,
    failure_detail,
)

TIME_FORMAT: Final = "%Y-%m-%dT%H:%MZ"
# A `Period` longer than this is refused: a single point forward-filled over it would expand
# without bound. Observed Periods are at most the requested chunk (7 days).
MAX_PERIOD: Final = timedelta(days=366)

_TIME: Final = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}Z")
_POSITION: Final = re.compile(r"[0-9]+")

_RawHeader = dict[str, str | None]


class ParseError(DocumentError):
    """A body that must fail its chunk. Fixed text only: no body content, no parser message."""


@dataclass(frozen=True)
class _Spec:
    """Where a dataset keeps what the parser reads, as observed (`docs/sources.md`)."""

    root: str
    value_element: str
    in_domain: str | None
    out_domain: str | None
    header: Callable[[_RawHeader, str], Header]


def _validate(model: type[Header]) -> Callable[[_RawHeader, str], Header]:
    def build(raw: _RawHeader, eic: str) -> Header:
        return model.model_validate(raw, context={"eic": eic})

    return build


_SPECS: Final[Mapping[str, _Spec]] = {
    ACTUAL_LOAD: _Spec(
        "GL_MarketDocument",
        "quantity",
        None,
        "outBiddingZone_Domain.mRID",
        _validate(LoadHeader),
    ),
    GENERATION_BY_TYPE: _Spec(
        "GL_MarketDocument",
        "quantity",
        "inBiddingZone_Domain.mRID",
        "outBiddingZone_Domain.mRID",
        _validate(GenerationHeader),
    ),
    DAY_AHEAD_PRICE: _Spec(
        "Publication_MarketDocument",
        "price.amount",
        "in_Domain.mRID",
        "out_Domain.mRID",
        _validate(PriceHeader),
    ),
}


@dataclass(frozen=True)
class SilverRow:
    """One interval, ready for the silver `MERGE` (T6b). `""` where the dataset has no column.

    The key is `zone`, `psr_type`, `direction`, `sequence`, `period_start_utc` and `resolution`;
    which of them a dataset's table holds follows D-33. `period_start_utc` is timezone-aware UTC.
    """

    zone: str
    psr_type: str
    direction: str
    sequence: str
    period_start_utc: datetime
    resolution: str
    value: float
    units: str
    value_hash: str


@dataclass(frozen=True)
class ParsedChunk:
    """Result of one body. `rows_read` counts published points, before any expansion (D-21)."""

    rows_read: int
    silver: tuple[SilverRow, ...] = field(default_factory=tuple)
    quarantine: tuple[QuarantineRecord, ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class _RawPoint:
    position: int
    text: str | None


@dataclass(frozen=True)
class _Period:
    start: datetime
    resolution: str
    step: timedelta
    count: int
    points: tuple[_RawPoint, ...]  # by position
    curve: str


@dataclass(frozen=True)
class _Series:
    raw: _RawHeader
    header: Header | None
    detail: str | None


@dataclass(frozen=True)
class _Published:
    number: int
    series: _Series
    start: datetime  # the Period's start
    resolution: str
    step: timedelta
    position: int
    text: str | None
    last_position: int  # the last position this point covers


def _child(element: ET.Element, name: str) -> ET.Element | None:
    return next((c for c in element if local_name(c.tag) == name), None)


def _text(element: ET.Element | None) -> str | None:
    return None if element is None else (element.text or "").strip()


def _children(element: ET.Element, name: str) -> list[ET.Element]:
    return [c for c in element if local_name(c.tag) == name]


def _time(element: ET.Element | None) -> datetime:
    text = _text(element)
    if text is None or _TIME.fullmatch(text) is None:
        raise ParseError("Period has no usable timeInterval")
    try:
        return datetime.strptime(text, TIME_FORMAT).replace(tzinfo=UTC)
    except ValueError:  # a shape that fits but is not a date, such as month 13
        raise ParseError("Period has no usable timeInterval") from None


def _read_period(element: ET.Element, curve: str | None, value_element: str) -> _Period:
    interval = _child(element, "timeInterval")
    if interval is None:
        raise ParseError("Period has no usable timeInterval")
    start = _time(_child(interval, "start"))
    end = _time(_child(interval, "end"))
    resolution = _text(_child(element, "resolution"))
    step = RESOLUTIONS.get(resolution) if resolution is not None else None
    if resolution is None or step is None:
        raise ParseError("Period has no usable resolution")
    length = end - start
    if length < step or length % step != timedelta(0):
        raise ParseError("Period is not a whole number of resolutions")
    if length > MAX_PERIOD:
        raise ParseError("Period is longer than allowed")
    if curve not in ("A01", "A03"):
        raise ParseError("unsupported curve type")
    count = length // step

    points: list[_RawPoint] = []
    for point in _children(element, "Point"):
        position = _text(_child(point, "position"))
        if position is None or _POSITION.fullmatch(position) is None:
            raise ParseError("point position is missing or not an integer")
        points.append(_RawPoint(int(position), _text(_child(point, value_element))))
    points.sort(key=lambda p: p.position)
    positions = [p.position for p in points]
    if len(set(positions)) != len(positions):
        raise ParseError("Period repeats a position")
    if curve == "A01" and positions != list(range(1, count + 1)):
        raise ParseError("A01 Period does not have one point per position")
    if curve == "A03":
        if not positions or positions[0] != 1:
            raise ParseError("A03 Period has no position 1")
        if positions[-1] > count:
            raise ParseError("A03 Period has a position outside its timeInterval")
    return _Period(start, resolution, step, count, tuple(points), curve)


def _raw_header(spec: _Spec, series: ET.Element) -> _RawHeader:
    def named(name: str | None) -> str | None:
        return None if name is None else _text(_child(series, name))

    psr = _child(series, "MktPSRType")
    return {
        "in_domain": named(spec.in_domain),
        "out_domain": named(spec.out_domain),
        "psr_type_code": None if psr is None else _text(_child(psr, "psrType")),
        "quantity_unit": named("quantity_Measure_Unit.name"),
        "currency": named("currency_Unit.name"),
        "price_unit": named("price_Measure_Unit.name"),
        "sequence_position": named("classificationSequence_AttributeInstanceComponent.position"),
    }


def _read_series(spec: _Spec, zone: Zone, element: ET.Element) -> _Series:
    raw = _raw_header(spec, element)
    try:
        return _Series(raw, spec.header(raw, zone.eic), None)
    except ValidationError as error:
        return _Series(raw, None, failure_detail(error))


def _published(dataset: Dataset, zone: Zone, root: ET.Element) -> list[_Published]:
    spec = _SPECS[dataset.name]
    published: list[_Published] = []
    for element in _children(root, "TimeSeries"):
        curve = _text(_child(element, "curveType"))
        periods = [
            _read_period(period, curve, spec.value_element)
            for period in _children(element, "Period")
        ]
        series = _read_series(spec, zone, element)
        for period in periods:
            for index, point in enumerate(period.points):
                nxt = period.points[index + 1].position if index + 1 < len(period.points) else None
                last = point.position
                if period.curve == "A03":
                    last = period.count if nxt is None else nxt - 1
                published.append(
                    _Published(
                        len(published),
                        series,
                        period.start,
                        period.resolution,
                        period.step,
                        point.position,
                        point.text,
                        last,
                    )
                )
    return published


def _quarantine(
    dataset: Dataset,
    zone: Zone,
    point: _Published,
    reason: Reason,
    detail: str | None,
    payload_hash: str,
) -> QuarantineRecord:
    record: dict[str, object] = {
        "dataset": dataset.name,
        "zone": zone.name,
        **point.series.raw,
        "period_start": point.start.strftime(TIME_FORMAT),
        "resolution": point.resolution,
        "position": point.position,
        "value": point.text,
    }
    return QuarantineRecord(
        route=dataset.name,
        record_hash=record_hash(record),
        record=canonical_record_json(record),
        reason=reason,
        detail=detail,
        payload_hash=payload_hash,
        page_offset=0,
    )


def parse_chunk(dataset: Dataset, zone: Zone, body: bytes) -> ParsedChunk:
    """Parse the body of one (dataset, zone, chunk). Raises `ParseError` (a `DocumentError`).

    Output order is deterministic: silver in order of first appearance of each key, quarantine
    in order of the published points.
    """
    spec = _SPECS.get(dataset.name)
    if spec is None:
        raise ValueError(f"unknown dataset: {dataset.name}")
    root = parse_root(body)
    if local_name(root.tag) != spec.root:
        raise ParseError("unexpected root element")
    payload_hash = hashlib.sha256(body).hexdigest()
    points = _published(dataset, zone, root)

    quarantined: dict[int, tuple[Reason, str | None]] = {}
    groups: dict[tuple[str, str, str, datetime, str], list[tuple[SilverRow, int]]] = {}
    for point in points:
        header = point.series.header
        if header is None:
            quarantined[point.number] = ("invalid_record", point.series.detail)
            continue
        try:
            value = PointValue.model_validate({"value": point.text}).value
        except ValidationError as error:
            quarantined[point.number] = ("invalid_record", failure_detail(error))
            continue
        digest = value_hash(value, header.units)
        for position in range(point.position, point.last_position + 1):
            start = point.start + (position - 1) * point.step
            row = SilverRow(
                zone.name,
                header.psr_type,
                header.direction,
                header.sequence,
                start,
                point.resolution,
                value,
                header.units,
                digest,
            )
            key = (row.psr_type, row.direction, row.sequence, start, row.resolution)
            groups.setdefault(key, []).append((row, point.number))

    silver: list[SilverRow] = []
    for copies in groups.values():
        if len({row.value_hash for row, _ in copies}) == 1:
            silver.append(copies[0][0])
            continue
        for _, number in copies:
            quarantined.setdefault(number, ("conflicting_duplicate", None))

    by_number = {point.number: point for point in points}
    records = tuple(
        _quarantine(dataset, zone, by_number[number], reason, detail, payload_hash)
        for number, (reason, detail) in sorted(quarantined.items())
    )
    return ParsedChunk(len(points), tuple(silver), records)
