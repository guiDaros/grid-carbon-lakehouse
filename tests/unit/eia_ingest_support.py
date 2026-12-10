"""A mocked EIA API and table readers for the ingestion run tests (specs/002, T10a).

`FakeEia` builds rows from each request's own labels, facets, `offset` and `length`, so any
window and page length works. It proves our code, not EIA behaviour. No network.
"""

import json
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import respx
from deltalake import DeltaTable

from gridcarbon.delta_io import read_rows

FAKE_KEY = "fake/eia+key=000000"
FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "eia"
LABEL = "%Y-%m-%dT%H"
HOUR = timedelta(hours=1)

REGION = "region-data"
FUEL = "fuel-type-data"
INTERCHANGE = "interchange-data"
ROUTES = (REGION, FUEL, INTERCHANGE)

Record = dict[str, object]
# (route, forecast, request number of that stream, request) -> a response, or None to go on.
Override = Callable[[str, bool, int, httpx.Request], httpx.Response | None]
# (route, forecast, request number of that stream, all rows of the request) edits in place.
Mutate = Callable[[str, bool, int, list[Record]], None]
Serve = Callable[[str, bool, httpx.Request], bytes]


def parse_label(label: str) -> datetime:
    return datetime.strptime(label, LABEL).replace(tzinfo=UTC)


def generated_rows(route: str, params: httpx.QueryParams) -> list[Record]:
    label, last = parse_label(params["start"]), parse_label(params["end"])
    rows: list[Record] = []
    while label <= last:
        base = 1000 + int(label.timestamp() // 3600) % 500
        for respondent in ("CISO", "ERCO"):
            facets: list[Record]
            if route == REGION:
                facets = [
                    {"respondent": respondent, "type": kind}
                    for kind in params.get_list("facets[type][]")
                ]
            elif route == FUEL:
                facets = [{"respondent": respondent, "fueltype": f} for f in ("NG", "SUN")]
            else:
                facets = [{"fromba": respondent, "toba": "AZPS"}]
            rows += [
                {
                    "period": label.strftime(LABEL),
                    **facet,
                    "value": str(base),
                    "value-units": "megawatthours",
                }
                for facet in facets
            ]
        label += HOUR
    return rows


class FakeEia:
    """Answers the three routes on `router` and records every request."""

    def __init__(self, router: respx.MockRouter) -> None:
        self.requests: list[tuple[str, bool, httpx.Request]] = []
        self.override: Override | None = None
        self.mutate: Mutate | None = None
        self.serve: Serve | None = None
        for route in ROUTES:
            router.get(host="api.eia.gov", path=f"/v2/electricity/rto/{route}/data/").mock(
                side_effect=self._handler(route)
            )

    def _handler(self, route: str) -> Callable[[httpx.Request], httpx.Response]:
        def handle(request: httpx.Request) -> httpx.Response:
            params = request.url.params
            forecast = "DF" in params.get_list("facets[type][]")
            number = 1 + sum(1 for r, f, _ in self.requests if (r, f) == (route, forecast))
            self.requests.append((route, forecast, request))
            if self.override is not None:
                response = self.override(route, forecast, number, request)
                if response is not None:
                    return response
            if self.serve is not None:
                return httpx.Response(200, content=self.serve(route, forecast, request))
            rows = generated_rows(route, params)
            if self.mutate is not None:
                self.mutate(route, forecast, number, rows)
            offset, length = int(params["offset"]), int(params["length"])
            page = {"total": str(len(rows)), "data": rows[offset : offset + length]}
            return httpx.Response(200, content=json.dumps({"response": page}).encode())

        return handle


def recorded(route: str, forecast: bool, request: httpx.Request) -> bytes:
    """The recorded body of this stream, ignoring the window asked for."""
    name = route.replace("-", "_")
    if route == REGION:
        name += "_forecast" if forecast else "_realised"
    return (FIXTURES / f"{name}_p1.json").read_bytes()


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
