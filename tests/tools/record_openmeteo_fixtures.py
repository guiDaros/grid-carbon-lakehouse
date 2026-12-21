"""Record Open-Meteo responses as test fixtures (specs/004-openmeteo-ingestion, T4, D-14).

    uv run --no-env-file python tests/tools/record_openmeteo_fixtures.py

Open-Meteo has no key (D-12) and its data is CC BY 4.0 (D-13), so bodies are written to
`tests/fixtures/openmeteo/` as received and committed, without a sanitizer. Per case it writes
the body (`<case>.json`) and `<case>.meta.json`: URL, parameters, HTTP status, `Content-Type`
and the time of the request.

Everything is fetched and checked before the first file is written, so a failure writes nothing.
It fails on a data case that does not return HTTP 200 with a non-empty `hourly.time`, on any
status other than 200 and 400, on a file over `MAX_FILE_BYTES` (or files over `MAX_TOTAL_BYTES`),
and it refuses an output folder that is not empty. One attempt per request, without retries, one
request per second.

The first case asks the Forecast API for `wind_speed_100m` alone. If it is refused or only
`null`, every other case asks for `wind_speed_120m` instead (D-17).

A probe records whatever the API answers, 200 or 400. Exit code 2 (files written) means that a
case answered differently from what was expected: a finding about the API, not a recorder
failure.
"""

import json
import re
import sys
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import Enum
from pathlib import Path
from typing import Final

import httpx

from gridcarbon.coverage import Mode, floor_hour
from gridcarbon.logging import configure_logging
from gridcarbon.sources.openmeteo.config import (
    FORECAST_HORIZON,
    MIN_REQUEST_INTERVAL_SECONDS,
    REPROCESSING_WINDOW,
    VARIABLE_NAMES,
    ZONES,
    Zone,
)
from gridcarbon.sources.openmeteo.requests import Params, data_url, request_params
from gridcarbon.sources.transport import REQUEST_TIMEOUT_SECONDS
from gridcarbon.windows import TimeWindow

FIXTURES_DIR: Final = Path(__file__).resolve().parents[1] / "fixtures" / "openmeteo"

# Well below the 500 KB default of `check-added-large-files`.
MAX_FILE_BYTES: Final = 100_000
MAX_TOTAL_BYTES: Final = 600_000

WIND_100M: Final = "wind_speed_100m"
WIND_120M: Final = "wind_speed_120m"

HOUR: Final = timedelta(hours=1)
DAY: Final = timedelta(days=1)
# Documentation says Historical Forecast data starts "around 2022", or in "2021 or 2022"; the
# first recorder run showed the host accepts dates from 2016-01-01 (OQ-2).
EARLIEST_PROBE_YEARS: Final = (2016, 2021, 2022)
# Before any documented coverage: what a date that is too early returns (OQ-2).
TOO_EARLY_YEAR: Final = 2015
_UNSAFE: Final = re.compile(r"[^A-Za-z0-9 _./:+,;()'\-°²%]")


class Expect(Enum):
    DATA = "data"
    PROBE = "probe"  # HTTP 200 or 400, whichever it is
    BAD_REQUEST = "bad_request"  # HTTP 400


@dataclass(frozen=True)
class Case:
    name: str
    mode: Mode
    zone: Zone
    window: TimeWindow  # source times `start` to `end`, both inclusive
    variables: tuple[str, ...]
    expect: Expect = Expect.DATA


@dataclass(frozen=True)
class Result:
    case: Case
    status: int
    body: bytes
    meta: bytes
    as_expected: bool


class RecorderError(Exception):
    """Recording failed; nothing was written. The message holds no URL or body."""


def _slug(zone: Zone) -> str:
    return zone.name.lower().replace("-", "_")


def probe_case(now: datetime) -> Case:
    """D-17: does the Forecast API serve `wind_speed_100m`?"""
    hour = floor_hour(now)
    window = TimeWindow(hour - REPROCESSING_WINDOW, hour + FORECAST_HORIZON)
    return Case(
        "probe_forecast_wind_100m_ciso", Mode.REGULAR, ZONES[0], window, (WIND_100M,), Expect.PROBE
    )


def build_cases(now: datetime, variables: tuple[str, ...]) -> tuple[Case, ...]:
    """The cases after the probe. `now` fixes the recent days and the horizon."""
    hour = floor_hour(now)
    today = hour.replace(hour=0)
    regular = TimeWindow(hour - REPROCESSING_WINDOW, hour + FORECAST_HORIZON)
    # Overlaps the past of `regular`, so that the two hosts can be compared (OQ-4).
    recent_days = TimeWindow(today - 3 * DAY, today)
    ciso = ZONES[0]

    cases = [
        Case(f"forecast_{_slug(zone)}", Mode.REGULAR, zone, regular, variables) for zone in ZONES
    ]
    cases += [
        Case(f"historical_{_slug(zone)}", Mode.BACKFILL, zone, recent_days, variables)
        for zone in ZONES
    ]
    cases += [
        Case(
            f"probe_historical_{year}_{_slug(zone)}",
            Mode.BACKFILL,
            zone,
            TimeWindow(datetime(year, 1, 1, tzinfo=UTC), datetime(year, 1, 1, 23, tzinfo=UTC)),
            variables,
            Expect.PROBE,
        )
        for year in EARLIEST_PROBE_YEARS
        for zone in ZONES
    ]
    early = datetime(TOO_EARLY_YEAR, 1, 1, tzinfo=UTC)
    cases += [
        Case(
            f"probe_historical_{TOO_EARLY_YEAR}_ciso",
            Mode.BACKFILL,
            ciso,
            TimeWindow(early, early + 23 * HOUR),
            variables,
            Expect.PROBE,
        ),
        # The latest past hour and the future on the historical host (OQ-5).
        Case(
            "probe_historical_around_now_ciso",
            Mode.BACKFILL,
            ciso,
            TimeWindow(hour - DAY, hour + FORECAST_HORIZON),
            variables,
            Expect.PROBE,
        ),
        Case(
            "probe_historical_far_future_ciso",
            Mode.BACKFILL,
            ciso,
            TimeWindow(today + 60 * DAY, today + 60 * DAY + 23 * HOUR),
            variables,
            Expect.PROBE,
        ),
        Case(
            "bad_request_unknown_variable",
            Mode.REGULAR,
            ciso,
            TimeWindow(hour, hour + 3 * HOUR),
            ("not_a_variable",),
            Expect.BAD_REQUEST,
        ),
    ]
    return tuple(cases)


def record(
    client: httpx.Client,
    out_dir: Path,
    *,
    now: datetime,
    sleep: Callable[[float], None] = time.sleep,
) -> tuple[Result, ...]:
    """Fetch every case, then write all files to `out_dir`, which must be empty or absent."""
    if out_dir.exists() and any(out_dir.iterdir()):
        # Files of an earlier recording would survive next to the new ones.
        raise RecorderError(f"{out_dir} is not empty; delete its files and run again")

    probe = _record_case(probe_case(now), client, now, sleep)
    variables = VARIABLE_NAMES
    if not _serves(probe, WIND_100M):
        variables = tuple(WIND_120M if name == WIND_100M else name for name in VARIABLE_NAMES)
    cases = build_cases(now, variables)
    results = (probe, *(_record_case(case, client, now, sleep) for case in cases))

    files: dict[str, bytes] = {}
    for result in results:
        files[f"{result.case.name}.json"] = result.body
        files[f"{result.case.name}.meta.json"] = result.meta
    for name, content in files.items():
        if len(content) > MAX_FILE_BYTES:
            raise RecorderError(f"{name} is {len(content)} bytes, over {MAX_FILE_BYTES}")
    total = sum(len(content) for content in files.values())
    if total > MAX_TOTAL_BYTES:
        raise RecorderError(f"the files total {total} bytes, over {MAX_TOTAL_BYTES}")

    out_dir.mkdir(parents=True, exist_ok=True)
    for name, content in files.items():
        (out_dir / name).write_bytes(content)
    return results


def _record_case(
    case: Case, client: httpx.Client, now: datetime, sleep: Callable[[float], None]
) -> Result:
    url = data_url(case.mode)
    params = request_params(case.zone, case.window, variables=case.variables)
    sleep(MIN_REQUEST_INTERVAL_SECONDS)
    try:
        response = client.get(
            url, params=params, timeout=REQUEST_TIMEOUT_SECONDS, follow_redirects=False
        )
    except Exception as error:
        # Broad on purpose, and `from None`: the message of an HTTP error can quote the URL.
        raise RecorderError(f"{case.name}: request failed ({type(error).__name__})") from None

    status = response.status_code
    if status not in (httpx.codes.OK, httpx.codes.BAD_REQUEST):
        raise RecorderError(f"{case.name}: HTTP {status}")
    body = response.content
    if case.expect is Expect.DATA and (status != httpx.codes.OK or not _times(body)):
        raise RecorderError(f"{case.name}: HTTP {status} without hourly data")

    if case.expect is Expect.BAD_REQUEST:
        as_expected = status == httpx.codes.BAD_REQUEST
    elif case.expect is Expect.DATA:
        # A requested variable that is only null is a finding (OQ-5, D-17).
        as_expected = all(_has_value(body, name) for name in case.variables)
    else:
        as_expected = True
    meta = _meta(case, url, params, status, response.headers.get("content-type", ""), now)
    return Result(case, status, body, meta, as_expected)


def _serves(probe: Result, variable: str) -> bool:
    return probe.status == httpx.codes.OK and _has_value(probe.body, variable)


def _hourly(body: bytes) -> dict[str, object]:
    """`hourly` of a data response; empty for any other body."""
    try:
        document = json.loads(body)
    except ValueError:
        return {}
    if not isinstance(document, dict) or "error" in document:
        return {}
    hourly = document.get("hourly")
    return hourly if isinstance(hourly, dict) else {}


def _times(body: bytes) -> list[object]:
    times = _hourly(body).get("time")
    return times if isinstance(times, list) else []


def _has_value(body: bytes, variable: str) -> bool:
    values = _hourly(body).get(variable)
    return isinstance(values, list) and any(value is not None for value in values)


def _meta(
    case: Case,
    url: str,
    params: Params,
    status: int,
    content_type: str,
    now: datetime,
) -> bytes:
    document = {
        "case": case.name,
        "expect": case.expect.value,
        "zone": case.zone.name,
        "url": url,
        "params": [list(pair) for pair in params],
        "http_status": status,
        "content_type": content_type,
        "recorded_at": now.astimezone(UTC).isoformat(),
    }
    return (json.dumps(document, indent=2) + "\n").encode()


def report(results: tuple[Result, ...]) -> Iterator[str]:
    """The lines to print: one block per case."""
    for result in results:
        flag = "" if result.as_expected else " NOT AS EXPECTED"
        yield f"{result.case.name}: HTTP {result.status}, {len(result.body)} bytes{flag}"
        try:
            document = json.loads(result.body)
        except ValueError:
            yield "  body is not JSON"
            continue
        if not isinstance(document, dict):
            yield "  body is not a JSON object"
            continue
        if "error" in document:
            yield f"  error={document['error']!r} reason={_safe(str(document.get('reason')))}"
            continue
        times = _times(result.body)
        if not times:
            yield "  no hourly.time"
            continue
        units = document.get("hourly_units")
        yield (
            f"  times={len(times)} {_safe(str(times[0]))}..{_safe(str(times[-1]))} "
            f"utc_offset_seconds={_safe(str(document.get('utc_offset_seconds')))}"
        )
        yield f"  hourly_units={_safe(str(units))}"
        for name in result.case.variables:
            values = _hourly(result.body).get(name)
            if not isinstance(values, list):
                yield f"  {name}: absent"
                continue
            present = [i for i, value in enumerate(values) if value is not None]
            span = (
                f", values from {_safe(str(times[present[0]]))} to {_safe(str(times[present[-1]]))}"
                if present
                else ""
            )
            yield f"  {name}: {len(values)} values, {len(values) - len(present)} null{span}"


def _safe(text: str, limit: int = 300) -> str:
    """Text from a response, reduced to a printable alphabet and cut."""
    return _UNSAFE.sub("?", text.strip())[:limit]


def main(
    out_dir: Path = FIXTURES_DIR,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> int:
    # Keeps the httpx loggers, which report URLs, at WARNING.
    configure_logging("WARNING")
    try:
        with httpx.Client(timeout=REQUEST_TIMEOUT_SECONDS) as client:
            results = record(client, out_dir, now=clock(), sleep=sleep)
    except RecorderError as error:
        print(f"FAIL - {error}; nothing written", file=sys.stderr)
        return 1
    except Exception as error:
        print(f"FAIL - unexpected error ({type(error).__name__})", file=sys.stderr)
        return 1

    for line in report(results):
        print(line)
    print(f"{len(results)} responses written to {out_dir}")
    unexpected = [result.case.name for result in results if not result.as_expected]
    if unexpected:
        print(f"NOT AS EXPECTED: {', '.join(unexpected)}")
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
