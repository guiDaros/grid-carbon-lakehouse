"""A mocked ENTSO-E API and table readers for the ingestion run tests (specs/003, T6, T7a).

`FakeEntsoe` answers the one endpoint from each request's own parameters: by default with the
sanitized fixture of the (dataset, zone), gzip-compressed on the wire as the real API does (D-34),
whatever the window asked for; or, with `windowed`, with a document generated for exactly the
requested window. It proves our code, not ENTSO-E behaviour. No network.
"""

import gzip
from collections.abc import Callable, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import respx
from deltalake import DeltaTable
from entsoe_parser_support import (
    DE_LU,
    ZONE_BY_NAME,
    document,
    generation_series,
    load_series,
    period,
    point,
    price_series,
)

from gridcarbon.delta_io import read_rows
from gridcarbon.sources.entsoe.config import (
    ACTUAL_LOAD,
    DAY_AHEAD_PRICE,
    GENERATION_BY_TYPE,
    ZONES,
)

FAKE_TOKEN = "fake/entsoe+token=000000"  # noqa: S105 - a test value
FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "entsoe"
HOUR = timedelta(hours=1)
DAY = timedelta(days=1)

DATASET_BY_DOCUMENT = {"A65": ACTUAL_LOAD, "A75": GENERATION_BY_TYPE, "A44": DAY_AHEAD_PRICE}
ZONE_BY_EIC = {zone.eic: zone.name for zone in ZONES}
DOMAIN_PARAMS = ("outBiddingZone_Domain", "in_Domain")
REQUEST_TIME = "%Y%m%d%H%M"

Record = dict[str, object]
# (request number, dataset, zone, request) -> a response, or None to go on with the default.
Override = Callable[[int, str, str, httpx.Request], httpx.Response | None]
# (dataset, zone, request) -> the body to send.
Serve = Callable[[str, str, httpx.Request], bytes]

NO_DATA = (FIXTURES / "no_data_actual_load_de_lu_2017.xml").read_bytes()


def fixture_body(dataset: str, zone: str) -> bytes:
    """The sanitized fixture `<dataset>_<zone>` as received (decoded)."""
    return (FIXTURES / f"{dataset}_{zone.lower().replace('-', '_')}.xml").read_bytes()


def gzipped(body: bytes) -> httpx.Response:
    """A 200 response as the data endpoints send it: gzip with `Content-Encoding`."""
    return httpx.Response(
        200,
        content=gzip.compress(body),
        headers={"Content-Type": "text/xml", "Content-Encoding": "gzip"},
    )


def acknowledgement(code: str) -> bytes:
    """The recorded no-data acknowledgement with another reason code."""
    return NO_DATA.replace(b"<code>999</code>", f"<code>{code}</code>".encode())


def requested_window(request: httpx.Request) -> tuple[datetime, datetime]:
    params = request.url.params
    return (
        datetime.strptime(params["periodStart"], REQUEST_TIME).replace(tzinfo=UTC),
        datetime.strptime(params["periodEnd"], REQUEST_TIME).replace(tzinfo=UTC),
    )


def windowed(dataset: str, zone: str, request: httpx.Request) -> bytes:
    """A document with hourly (`PT60M`, `A01`) values for exactly the requested window."""
    return windowed_between(dataset, zone, *requested_window(request))


def windowed_between(dataset: str, zone: str, start: datetime, end: datetime) -> bytes:
    """The same document for `[start, end)`."""
    stamp = "%Y-%m-%dT%H:%MZ"
    count = (end - start) // HOUR
    eic = ZONE_BY_NAME[zone].eic
    element = "price.amount" if dataset == DAY_AHEAD_PRICE else "quantity"
    points = [point(i, str(100 + i), element) for i in range(1, count + 1)]
    window = period(start.strftime(stamp), end.strftime(stamp), "PT60M", points)
    if dataset == ACTUAL_LOAD:
        return document(load_series([window], "A01", eic=eic))
    if dataset == GENERATION_BY_TYPE:
        return document(generation_series([window], psr="B10", curve="A01", eic=eic))
    return document(price_series([window], curve="A01", eic=eic), root="Publication_MarketDocument")


class FakeEntsoe:
    """Answers the ENTSO-E endpoint on `router` and records every request."""

    def __init__(self, router: respx.MockRouter) -> None:
        self.requests: list[tuple[str, str, httpx.Request]] = []
        self.override: Override | None = None
        self.serve: Serve | None = None
        router.get(host="web-api.tp.entsoe.eu", path="/api").mock(side_effect=self._handle)

    def _handle(self, request: httpx.Request) -> httpx.Response:
        params = request.url.params
        dataset = DATASET_BY_DOCUMENT[params["documentType"]]
        (zone,) = {ZONE_BY_EIC[params[name]] for name in DOMAIN_PARAMS if name in params}
        self.requests.append((dataset, zone, request))
        if self.override is not None:
            response = self.override(len(self.requests), dataset, zone, request)
            if response is not None:
                return response
        if self.serve is not None:
            return gzipped(self.serve(dataset, zone, request))
        return gzipped(fixture_body(dataset, zone))

    def pairs(self) -> list[tuple[str, str]]:
        return [(dataset, zone) for dataset, zone, _ in self.requests]


def load_document(values: Sequence[str | None], start: str = "2026-12-15T00:00Z") -> bytes:
    """A DE-LU `A65` document of `PT15M` points, one per value; `None` is a point without value."""
    count = len(values)
    end = (
        datetime.strptime(start, "%Y-%m-%dT%H:%MZ").replace(tzinfo=UTC)
        + timedelta(minutes=15 * count)
    ).strftime("%Y-%m-%dT%H:%MZ")
    points = [point(i, value) for i, value in enumerate(values, start=1)]
    return document(load_series([period(start, end, "PT15M", points)], "A01", eic=DE_LU.eic))


class FakeTime:
    """A monotonic clock that moves only when something sleeps."""

    def __init__(self) -> None:
        self.now = 1000.0
        self.sleeps: list[float] = []

    def clock(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


def table_rows(uri: str) -> list[Record]:
    """Every row of the table at a local `uri`, in a stable order; empty if there is no table."""
    if not DeltaTable.is_deltatable(uri):
        return []
    return sorted(read_rows(DeltaTable(uri)), key=repr)


def table_version(uri: str) -> int | None:
    return DeltaTable(uri).version() if DeltaTable.is_deltatable(uri) else None
