"""Record ENTSO-E responses as test fixtures (specs/003-entsoe-ingestion, T4, D-15). Run by a human.

    uv run --no-env-file python tests/tools/record_entsoe_fixtures.py

Reads the token from the `ENTSOE_API_TOKEN` environment variable only (not from `.env`). Output
goes to `tests/fixtures/entsoe-raw/`, which is git-ignored: raw responses are not committed (D-27).
Run `sanitize_entsoe_fixtures.py` next. Per case it writes the response body bytes (`<case>.xml`)
and `<case>.meta.json`: the request parameters without the token, the HTTP status, and the
`Content-Type` and `Content-Encoding` headers.

Everything is fetched and checked before the first file is written, so a failure writes nothing.
It fails on a token echoed in a body, a header or a file to be saved, a data case that does not
return HTTP 200 and at least one `TimeSeries`, a `DOCTYPE`, or a file over `MAX_FILE_BYTES`
(or files over `MAX_TOTAL_BYTES`). An output folder that is not empty is refused.

Two cases are expected failures, recorded as evidence: a valid query without data (HTTP 200,
acknowledgement, reason 999) and an invalid parameter (HTTP 400, reason 999). If one comes back
differently, the files are still written, the case is reported as NOT AS EXPECTED and the exit
code is 2: that is a finding about ENTSO-E (OQ-3), not a recorder failure.

Messages are built from fixed text, status codes, exception class names and sanitised element
names and values: never from a URL, an exception message or a raw body. One attempt per request,
without retries, one request per second.
"""

import json
import os
import re
import sys
import time
import xml.etree.ElementTree as ET
from collections import Counter
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import Enum
from pathlib import Path
from typing import Final

import httpx
from pydantic import SecretStr

from gridcarbon.echo import MIN_SECRET_LENGTH, contains_secret
from gridcarbon.logging import configure_logging
from gridcarbon.sources.entsoe.config import (
    ACTUAL_LOAD,
    BASE_URL,
    DATASETS,
    DAY_AHEAD_PRICE,
    GENERATION_BY_TYPE,
    MIN_REQUEST_INTERVAL_SECONDS,
    TOKEN_PARAM,
    ZONES,
    Dataset,
    Zone,
)
from gridcarbon.sources.entsoe.documents import DocumentError, Kind, classify
from gridcarbon.sources.entsoe.requests import Params, request_params
from gridcarbon.sources.transport import REQUEST_TIMEOUT_SECONDS
from gridcarbon.windows import TimeWindow

# Raw responses stay local and git-ignored (D-27); `sanitize_entsoe_fixtures.py` makes the
# committed fixtures from them.
FIXTURES_DIR: Final = Path(__file__).resolve().parents[1] / "fixtures" / "entsoe-raw"

# Well below the 500 KB default of `check-added-large-files`.
MAX_FILE_BYTES: Final = 300_000
MAX_TOTAL_BYTES: Final = 1_500_000

DAY: Final = timedelta(days=1)
ENV_VARIABLE: Final = "ENTSOE_API_TOKEN"

# The last clock change in Europe before this spec was written (2026-10-25, 03:00 CEST to 02:00
# CET). The window is the whole local day, 25 hours, in UTC (OQ-7).
DST_WINDOW: Final = TimeWindow(
    datetime(2026, 10, 24, 22, tzinfo=UTC), datetime(2026, 10, 25, 23, tzinfo=UTC)
)
# CANDIDATE, not a fact: day-ahead prices are said to have moved to 15 minutes on 2025-10-01.
# A window around it may hold both resolutions in one response (OQ-2). Whether it does is reported.
MTU_CHANGE_WINDOW: Final = TimeWindow(
    datetime(2025, 9, 30, tzinfo=UTC), datetime(2025, 10, 2, tzinfo=UTC)
)
# DE-LU has existed as a bidding zone since 2018-10-01 (before it: DE-AT-LU). A well-formed query
# for its code in 2017 should find nothing, which is "no data" and not "wrong parameters".
NO_DATA_WINDOW: Final = TimeWindow(
    datetime(2017, 1, 1, tzinfo=UTC), datetime(2017, 1, 2, tzinfo=UTC)
)
# Not an EIC code. The query is otherwise valid, so the answer should be HTTP 400.
INVALID_ZONE: Final = Zone("INVALID", "NOT-AN-EIC")

# Reported per series: element names that mean "in" or "out" of an area.
DOMAIN_ELEMENTS: Final = frozenset(
    {
        "in_Domain.mRID",
        "out_Domain.mRID",
        "inBiddingZone_Domain.mRID",
        "outBiddingZone_Domain.mRID",
    }
)
MAX_SHOWN_VALUES: Final = 12
# Root children whose value is printed; of the others only the name is.
HEADER_VALUES: Final = frozenset({"type", "process.processType", "revisionNumber"})
# Values and names that come from a response are reduced to this alphabet before they are printed.
_UNSAFE: Final = re.compile(r"[^A-Za-z0-9 _./:+=,;()\-]")
_RESOLUTION_MINUTES: Final = {"PT15M": 15, "PT30M": 30, "PT60M": 60}


class Expect(Enum):
    DATA = "data"
    NO_DATA = "no_data"  # HTTP 200, acknowledgement, reason 999
    BAD_REQUEST = "bad_request"  # HTTP 400, acknowledgement, reason 999


@dataclass(frozen=True)
class Case:
    name: str
    dataset: Dataset
    zone: Zone
    window: TimeWindow
    expect: Expect = Expect.DATA
    saved: bool = True  # False: only the size and the shape are reported


class RecorderError(Exception):
    """Recording failed; nothing was written. The message holds no token, URL or body."""


def _dataset(name: str) -> Dataset:
    return next(dataset for dataset in DATASETS if dataset.name == name)


def build_cases(now: datetime) -> tuple[Case, ...]:
    """The cases of one run. `now` fixes the "recent complete day" and "tomorrow"."""
    today = now.astimezone(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
    yesterday = TimeWindow(today - DAY, today)
    price = _dataset(DAY_AHEAD_PRICE)
    de_lu = ZONES[0]
    cases = [
        Case(f"{dataset.name}_{zone.name.lower().replace('-', '_')}", dataset, zone, yesterday)
        for dataset in (_dataset(GENERATION_BY_TYPE), _dataset(ACTUAL_LOAD), price)
        for zone in ZONES
    ]
    cases += [
        # Today and tomorrow, for the "end + 48 h" rule (D-16). Tomorrow is published around
        # midday CET: before that, only today may come back, which is reported.
        Case(
            "day_ahead_price_de_lu_with_tomorrow", price, de_lu, TimeWindow(today, today + 2 * DAY)
        ),
        *(Case(f"dst_{dataset.name}_de_lu", dataset, de_lu, DST_WINDOW) for dataset in DATASETS),
        Case("mtu_change_candidate_day_ahead_price_de_lu", price, de_lu, MTU_CHANGE_WINDOW),
        Case(
            "no_data_actual_load_de_lu_2017",
            _dataset(ACTUAL_LOAD),
            de_lu,
            NO_DATA_WINDOW,
            Expect.NO_DATA,
        ),
        Case(
            "bad_request_actual_load_invalid_domain",
            _dataset(ACTUAL_LOAD),
            INVALID_ZONE,
            yesterday,
            Expect.BAD_REQUEST,
        ),
        # The size of a regular run's longest request (OQ-6). Echo-checked, reported, not saved.
        Case(
            "size_probe_generation_by_type_de_lu_7d",
            _dataset(GENERATION_BY_TYPE),
            de_lu,
            TimeWindow(today - 7 * DAY, today),
            saved=False,
        ),
    ]
    return tuple(cases)


@dataclass(frozen=True)
class Summary:
    """What one document shows (OQ-1, OQ-2, OQ-7, OQ-10). Names and values are sanitised."""

    root: str
    series: int
    points: int
    resolutions: Mapping[str, int]
    curve_types: Mapping[str, int]
    domain_usage: Mapping[str, int]  # "in_Domain.mRID+out_Domain.mRID": series count
    domain_values: Mapping[str, tuple[str, ...]]
    discriminators: Mapping[str, str]  # leaf path of a series: its distinct values, or their count
    header: Mapping[str, str]
    first_start: str
    last_end: str
    short_periods: int  # Periods with fewer points than their interval holds (A03, OQ-2)
    unknown_resolutions: int


@dataclass(frozen=True)
class Result:
    case: Case
    status: int
    content_type: str
    content_encoding: str
    body: bytes
    wire_bytes: int
    params: bytes  # the JSON to be saved
    as_expected: bool
    note: str
    summary: Summary | None


def record(
    token: SecretStr,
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

    results = tuple(_record_case(case, token, client, sleep) for case in build_cases(now))

    files: dict[str, bytes] = {}
    for result in results:
        if result.case.saved:
            files[f"{result.case.name}.xml"] = result.body
            files[f"{result.case.name}.meta.json"] = result.params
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
    case: Case, token: SecretStr, client: httpx.Client, sleep: Callable[[float], None]
) -> Result:
    params = request_params(case.dataset, case.zone, case.window)
    sleep(MIN_REQUEST_INTERVAL_SECONDS)
    response = _get(case, params, token, client)

    # Before anything else, whatever the status (D-12, OQ-4).
    headers = "\n".join(f"{name}: {value}" for name, value in response.headers.items())
    if contains_secret(response.content, token) or contains_secret(headers.encode(), token):
        raise RecorderError(
            f"{case.name}: the response echoes the token (HTTP {response.status_code})"
        )
    content_type = response.headers.get("content-type", "")
    content_encoding = response.headers.get("content-encoding", "")
    meta = _serialise_meta(
        case, params, response.status_code, content_type, content_encoding, token
    )

    body = response.content
    if b"<!DOCTYPE" in body:
        raise RecorderError(
            f"{case.name}: the response holds a DOCTYPE (HTTP {response.status_code})"
        )
    kind, summary = _inspect(body)
    as_expected, note = _check_expectation(case, response.status_code, kind, summary)
    if case.expect is Expect.DATA and not as_expected:
        raise RecorderError(
            f"{case.name}: {note} ({_describe(response.status_code, content_type)})"
        )
    return Result(
        case,
        response.status_code,
        content_type,
        content_encoding,
        body,
        response.num_bytes_downloaded,
        meta,
        as_expected,
        note,
        summary,
    )


def _get(case: Case, params: Params, token: SecretStr, client: httpx.Client) -> httpx.Response:
    try:
        return client.get(
            BASE_URL,
            params=(*params, (TOKEN_PARAM, token.get_secret_value())),
            timeout=REQUEST_TIMEOUT_SECONDS,
            follow_redirects=False,
        )
    except Exception as error:
        # Broad on purpose, and `from None`: the message of an HTTP error can quote the URL.
        raise RecorderError(f"{case.name}: request failed ({type(error).__name__})") from None


def _describe(status: int, content_type: str) -> str:
    return f"HTTP {status}, content type {_safe(content_type, 60)}"


def _inspect(body: bytes) -> tuple[Kind | None, Summary | None]:
    """The kind of the body (None if unrecognised) and its summary (None if not well-formed)."""
    try:
        kind: Kind | None = classify(body).kind
    except DocumentError:
        kind = None
    try:
        # S314: a body with a DOCTYPE is refused by the caller, so Expat has no entity to expand.
        root = ET.fromstring(body)  # noqa: S314
    except ET.ParseError:
        return kind, None
    return kind, summarise(root)


def _check_expectation(
    case: Case, status: int, kind: Kind | None, summary: Summary | None
) -> tuple[bool, str]:
    if case.expect is Expect.DATA:
        if status != httpx.codes.OK:
            return False, "expected HTTP 200"
        if kind is None or summary is None:
            return False, "the body is not a recognised document"
        if kind is Kind.NO_DATA:
            return False, "returned the no-data acknowledgement"
        if summary.series == 0:
            return False, "returned no TimeSeries"
        return True, "data"
    wanted = httpx.codes.OK if case.expect is Expect.NO_DATA else httpx.codes.BAD_REQUEST
    if status != wanted:
        return False, f"expected HTTP {int(wanted)}, got {status}"
    if kind is not Kind.NO_DATA:
        return False, "expected an acknowledgement with reason 999"
    return True, "as expected"


def summarise(root: ET.Element) -> Summary:
    """Counts and distinct values only; every name or value is sanitised for printing."""
    resolutions: Counter[str] = Counter()
    curves: Counter[str] = Counter()
    usage: Counter[str] = Counter()
    domains: dict[str, set[str]] = {}
    discriminators: dict[str, set[str]] = {}
    starts: list[str] = []
    ends: list[str] = []
    series = points = short = unknown = 0
    for element in root.iter():
        if _local(element.tag) != "TimeSeries":
            continue
        series += 1
        used: set[str] = set()
        for child in element:
            if _local(child.tag) == "Period":
                counted = _period(child, resolutions, starts, ends)
                points += counted[0]
                short += counted[1]
                unknown += counted[2]
                continue
            for path, text in _leaves(child, _local(child.tag)):
                if path == "curveType":
                    curves[_safe(text)] += 1
                elif path in DOMAIN_ELEMENTS:
                    used.add(path)
                    domains.setdefault(path, set()).add(_safe(text, 24))
                else:
                    discriminators.setdefault(path, set()).add(_safe(text, 40))
        usage["+".join(sorted(used)) or "(none)"] += 1
    header = {
        _local(child.tag): _safe(child.text or "", 40)
        for child in root
        if len(child) == 0 and _local(child.tag) in HEADER_VALUES
    }
    header |= {_local(child.tag): "" for child in root if _local(child.tag) not in HEADER_VALUES}
    return Summary(
        root=_safe(_local(root.tag), 60),
        series=series,
        points=points,
        resolutions=dict(resolutions),
        curve_types=dict(curves),
        domain_usage=dict(usage),
        domain_values={path: tuple(sorted(values)) for path, values in domains.items()},
        discriminators={path: _shown(values) for path, values in sorted(discriminators.items())},
        header=header,
        first_start=min(starts, default=""),
        last_end=max(ends, default=""),
        short_periods=short,
        unknown_resolutions=unknown,
    )


def _period(
    period: ET.Element, resolutions: Counter[str], starts: list[str], ends: list[str]
) -> tuple[int, int, int]:
    """(points, 1 if fewer points than the interval holds, 1 if the resolution is unknown)."""
    resolution = ""
    start = end = ""
    positions = 0
    for child in period:
        name = _local(child.tag)
        if name == "resolution":
            resolution = (child.text or "").strip()
        elif name == "timeInterval":
            for bound in child:
                if _local(bound.tag) == "start":
                    start = (bound.text or "").strip()
                elif _local(bound.tag) == "end":
                    end = (bound.text or "").strip()
        elif name == "Point":
            positions += 1
    resolutions[_safe(resolution)] += 1
    if start:
        starts.append(_safe(start, 24))
    if end:
        ends.append(_safe(end, 24))
    minutes = _RESOLUTION_MINUTES.get(resolution)
    if minutes is None:
        return positions, 0, 1
    return positions, int(positions < _intervals(start, end, minutes)), 0


def _intervals(start: str, end: str, minutes: int) -> int:
    try:
        first = datetime.strptime(start, "%Y-%m-%dT%H:%MZ").replace(tzinfo=UTC)
        last = datetime.strptime(end, "%Y-%m-%dT%H:%MZ").replace(tzinfo=UTC)
    except ValueError:
        return 0
    return int((last - first).total_seconds() // (60 * minutes))


def _leaves(element: ET.Element, path: str) -> Iterator[tuple[str, str]]:
    """Leaf elements below `element` as (path of local names, stripped text)."""
    if len(element) == 0:
        yield path, (element.text or "").strip()
        return
    for child in element:
        yield from _leaves(child, f"{path}/{_local(child.tag)}")


def _shown(values: set[str]) -> str:
    if len(values) > MAX_SHOWN_VALUES:
        return f"{len(values)} distinct"
    return ", ".join(sorted(values))


def _local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _safe(text: str, limit: int = 40) -> str:
    """Text from a response, reduced to a printable alphabet and cut."""
    return _UNSAFE.sub("?", text.strip())[:limit]


def _serialise_meta(
    case: Case,
    params: Params,
    status: int,
    content_type: str,
    content_encoding: str,
    token: SecretStr,
) -> bytes:
    document = {
        "case": case.name,
        "expect": case.expect.value,
        "dataset": case.dataset.name,
        "zone": case.zone.name,
        "params": [list(pair) for pair in params],
        "http_status": status,
        "content_type": content_type,
        "content_encoding": content_encoding,
    }
    content = (json.dumps(document, indent=2) + "\n").encode()
    if contains_secret(content, token):
        raise RecorderError(f"{case.name}: the metadata to be saved holds the token")
    return content


def report(results: tuple[Result, ...]) -> Iterator[str]:
    """The lines to print: one block per case."""
    for result in results:
        case = result.case
        encoding = _safe(result.content_encoding, 30) or "none"
        yield (
            f"{case.name}: HTTP {result.status}, content-type {_safe(result.content_type, 60)}, "
            f"encoding {encoding}, {len(result.body)} bytes decoded, {result.wire_bytes} on the "
            f"wire, {'saved' if case.saved else 'NOT saved'}"
        )
        if not result.as_expected:
            yield f"  NOT AS EXPECTED ({case.expect.value}): {result.note}"
        elif case.expect is not Expect.DATA:
            yield f"  as expected ({case.expect.value}): {result.note}"
        summary = result.summary
        if summary is None:
            yield "  body is not well-formed XML"
            continue
        yield (
            f"  root={summary.root} TimeSeries={summary.series} points={summary.points} "
            f"span={summary.first_start}..{summary.last_end} "
            f"periods-with-omitted-points={summary.short_periods} "
            f"periods-with-unknown-resolution={summary.unknown_resolutions}"
        )
        yield f"  resolutions: {_counts(summary.resolutions)}"
        yield f"  curve types: {_counts(summary.curve_types)}"
        yield f"  domain usage per series: {_counts(summary.domain_usage)}"
        for path, values in summary.domain_values.items():
            yield f"  {path}: {', '.join(values)}"
        for path, shown in summary.discriminators.items():
            yield f"  series field {path}: {shown}"
        yield f"  header: {', '.join(f'{k}={v}' if v else k for k, v in summary.header.items())}"


def _counts(counts: Mapping[str, int]) -> str:
    return ", ".join(f"{name or '(none)'}={count}" for name, count in sorted(counts.items())) or "-"


def main(
    out_dir: Path = FIXTURES_DIR,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> int:
    # Keeps the httpx loggers, which report URLs with the token, at WARNING.
    configure_logging("WARNING")
    value = os.environ.get(ENV_VARIABLE, "")
    if len(value) < MIN_SECRET_LENGTH or any(c.isspace() or not c.isprintable() for c in value):
        print(f"FAIL - set {ENV_VARIABLE} to your token, without spaces", file=sys.stderr)
        return 1
    try:
        with httpx.Client(timeout=REQUEST_TIMEOUT_SECONDS) as client:
            results = record(SecretStr(value), client, out_dir, now=clock(), sleep=sleep)
    except RecorderError as error:
        print(f"FAIL - {error}; nothing written", file=sys.stderr)
        return 1
    except Exception as error:
        # A traceback would bypass redaction; the class name is enough to investigate.
        print(f"FAIL - unexpected error ({type(error).__name__})", file=sys.stderr)
        return 1

    for line in report(results):
        print(line)
    saved = [result for result in results if result.case.saved]
    unexpected = [result.case.name for result in results if not result.as_expected]
    print(
        f"Token not found (raw, URL-encoded, base64) in any of {len(results)} responses "
        f"or {2 * len(saved)} saved files"
    )
    print(f"Written to {out_dir}")
    if unexpected:
        print(f"NOT AS EXPECTED: {', '.join(unexpected)}")
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
