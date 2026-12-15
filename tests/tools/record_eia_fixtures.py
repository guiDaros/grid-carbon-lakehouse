"""Record EIA responses as test fixtures (specs/002-eia-ingestion, D-35). Run by a human.

    uv run python tests/tools/record_eia_fixtures.py

Reads the key from the `EIA_API_KEY` environment variable only (not from `.env`). Per page it
writes the response body bytes and a JSON file of the request parameters without the key.

Everything is fetched and checked before the first file is written, so a failure writes
nothing. It fails on an echoed key, a configured respondent without rows, rows outside the
requested filters, a row count other than `total`, or a file over `MAX_FILE_BYTES`.

Messages are built from fixed text, status codes and exception class names: never from a URL,
a response body or an exception message. One attempt per request, without retries.
"""

import json
import os
import sys
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Final

import httpx
from pydantic import SecretStr

from gridcarbon.coverage import Stream
from gridcarbon.echo import MIN_SECRET_LENGTH, contains_secret
from gridcarbon.logging import configure_logging
from gridcarbon.sources.credentials import status_failure
from gridcarbon.sources.eia.config import (
    MIN_REQUEST_INTERVAL_SECONDS,
    PAGE_LENGTH,
    RESPONDENTS,
    ROUTE_FACETS,
)
from gridcarbon.sources.eia.planner import FUEL_TYPE, INTERCHANGE, REGION_FORECAST, REGION_REALISED
from gridcarbon.sources.eia.requests import Params, data_url, request_params
from gridcarbon.sources.transport import REQUEST_TIMEOUT_SECONDS
from gridcarbon.windows import TimeWindow

FIXTURES_DIR: Final = Path(__file__).resolve().parents[1] / "fixtures" / "eia"

# Three long-published hours (AC-3), around midday in both areas. All cases share them, so
# that `NG` and the fuel types can be compared label by label (AC-25).
WINDOW: Final = TimeWindow(
    datetime(2025, 1, 15, 18, tzinfo=UTC), datetime(2025, 1, 15, 21, tzinfo=UTC)
)
PAGED_LENGTH: Final = 10
# Stops a filter that EIA ignores from paging through every balancing authority.
MAX_PAGES: Final = 20
# Well below the 500 KB default of `check-added-large-files`.
MAX_FILE_BYTES: Final = 100_000


@dataclass(frozen=True)
class Case:
    name: str
    stream: Stream
    length: int = PAGE_LENGTH
    min_pages: int = 1


CASES: Final[tuple[Case, ...]] = (
    Case("region_data_realised", REGION_REALISED),
    Case("region_data_forecast", REGION_FORECAST),
    Case("fuel_type_data", FUEL_TYPE),
    Case("interchange_data", INTERCHANGE),
    Case("fuel_type_data_paged", FUEL_TYPE, length=PAGED_LENGTH, min_pages=2),
    Case("interchange_data_paged", INTERCHANGE, length=PAGED_LENGTH, min_pages=2),
)


class RecorderError(Exception):
    """Recording failed; nothing was written. The message holds no key, URL or body."""


@dataclass(frozen=True)
class Page:
    body: bytes
    params: bytes


@dataclass(frozen=True)
class Recording:
    case: Case
    pages: tuple[Page, ...]
    rows_per_respondent: Mapping[str, int]
    first_period: str
    last_period: str


def record(
    key: SecretStr,
    client: httpx.Client,
    out_dir: Path,
    sleep: Callable[[float], None] = time.sleep,
) -> tuple[Recording, ...]:
    """Fetch every case, then write all files to `out_dir`, which must be empty or absent."""
    if out_dir.exists() and any(out_dir.iterdir()):
        # Pages of an earlier recording would survive next to the new ones.
        raise RecorderError(f"{out_dir} is not empty; delete its files and run again")

    recordings = tuple(_record_case(case, key, client, sleep) for case in CASES)
    files: dict[str, bytes] = {}
    for recording in recordings:
        for number, page in enumerate(recording.pages, start=1):
            files[f"{recording.case.name}_p{number}.json"] = page.body
            files[f"{recording.case.name}_p{number}.params.json"] = page.params
    for name, content in files.items():
        if len(content) > MAX_FILE_BYTES:
            raise RecorderError(f"{name} is larger than {MAX_FILE_BYTES} bytes")

    out_dir.mkdir(parents=True, exist_ok=True)
    for name, content in files.items():
        (out_dir / name).write_bytes(content)
    return recordings


def _record_case(
    case: Case, key: SecretStr, client: httpx.Client, sleep: Callable[[float], None]
) -> Recording:
    pages: list[Page] = []
    rows: list[Mapping[str, object]] = []
    expected: int | None = None
    while expected is None or len(rows) < expected:
        if len(pages) == MAX_PAGES:
            raise RecorderError(f"{case.name}: more than {MAX_PAGES} pages")
        params = request_params(case.stream, WINDOW, offset=len(rows), length=case.length)
        sleep(MIN_REQUEST_INTERVAL_SECONDS)
        body = _get(case, params, key, client)
        total, page_rows = _parse(case, body)
        if expected is not None and total != expected:
            raise RecorderError(f"{case.name}: total differs between pages")
        expected = total
        pages.append(Page(body, _serialise_params(case, params, key)))
        rows += page_rows
        if not page_rows:
            break

    if len(rows) != expected:
        raise RecorderError(f"{case.name}: received {len(rows)} rows, total says {expected}")
    _check_rows(case, params, rows)
    if len(pages) < case.min_pages:
        raise RecorderError(f"{case.name}: expected at least {case.min_pages} pages")

    respondent_facet = ROUTE_FACETS[case.stream.route][0]
    counts = {
        respondent: sum(row[respondent_facet] == respondent for row in rows)
        for respondent in RESPONDENTS
    }
    periods = sorted(str(row["period"]) for row in rows)
    return Recording(case, tuple(pages), counts, periods[0], periods[-1])


def _get(case: Case, params: Params, key: SecretStr, client: httpx.Client) -> bytes:
    try:
        response = client.get(
            data_url(case.stream.route), params=(*params, ("api_key", key.get_secret_value()))
        )
    except Exception as error:
        # Broad on purpose, and `from None`: the message of an HTTP error can quote the URL.
        raise RecorderError(f"{case.name}: request failed ({type(error).__name__})") from None
    # Before anything else, whatever the status (D-12).
    if contains_secret(response.content, key):
        raise RecorderError(
            f"{case.name}: the response echoes the API key (HTTP {response.status_code})"
        )
    failure = status_failure(response.status_code)
    if failure is not None:
        raise RecorderError(f"{case.name}: {failure}")
    return response.content


def _parse(case: Case, body: bytes) -> tuple[int, list[Mapping[str, object]]]:
    """`total` and the rows: only what the checks need. The envelope model is T5b."""
    unexpected = RecorderError(f"{case.name}: unexpected response")
    try:
        # `object`: json.loads returns Any; the shape is checked below.
        document: object = json.loads(body.decode("utf-8"))
    except ValueError:  # JSONDecodeError and UnicodeDecodeError
        raise unexpected from None
    response = document.get("response") if isinstance(document, dict) else None
    if not isinstance(response, dict):
        raise unexpected
    total, data = response.get("total"), response.get("data")
    if isinstance(total, str) and total.isdecimal():
        total = int(total)
    if not isinstance(total, int) or not isinstance(data, list):
        raise unexpected
    if not all(isinstance(row, dict) for row in data):
        raise unexpected
    return total, data


def _check_rows(case: Case, params: Params, rows: list[Mapping[str, object]]) -> None:
    """Every row obeys the facet filters, and every respondent has at least one row."""
    requested: dict[str, set[object]] = {}
    for name, value in params:
        if name.startswith("facets["):
            requested.setdefault(name.removeprefix("facets[").removesuffix("][]"), set()).add(value)
    for facet, values in requested.items():
        for row in rows:
            value_in_row = row.get(facet)
            if not isinstance(value_in_row, str) or value_in_row not in values:
                raise RecorderError(f"{case.name}: a row does not match the {facet} filter")
    if not all(isinstance(row.get("period"), str) for row in rows):
        raise RecorderError(f"{case.name}: a row has no period")

    respondent_facet = ROUTE_FACETS[case.stream.route][0]
    present = {row[respondent_facet] for row in rows}
    for respondent in RESPONDENTS:
        if respondent not in present:
            raise RecorderError(f"{case.name}: zero rows for {case.stream.route}/{respondent}")


def _serialise_params(case: Case, params: Params, key: SecretStr) -> bytes:
    document = {"route": case.stream.route, "params": [list(pair) for pair in params]}
    content = (json.dumps(document, indent=2) + "\n").encode()
    if contains_secret(content, key):
        raise RecorderError(f"{case.name}: the parameters to be saved hold the API key")
    return content


def main(out_dir: Path = FIXTURES_DIR, sleep: Callable[[float], None] = time.sleep) -> int:
    # Keeps the httpx loggers, which report URLs with the key, at WARNING.
    configure_logging("WARNING")
    value = os.environ.get("EIA_API_KEY", "")
    if len(value) < MIN_SECRET_LENGTH or any(c.isspace() or not c.isprintable() for c in value):
        print("FAIL - set EIA_API_KEY to your key, without spaces", file=sys.stderr)
        return 1
    try:
        with httpx.Client(timeout=REQUEST_TIMEOUT_SECONDS) as client:
            recordings = record(SecretStr(value), client, out_dir, sleep)
    except RecorderError as error:
        print(f"FAIL - {error}; nothing written", file=sys.stderr)
        return 1
    except Exception as error:
        # A traceback would bypass redaction; the class name is enough to investigate.
        print(f"FAIL - unexpected error ({type(error).__name__})", file=sys.stderr)
        return 1

    for recording in recordings:
        start, end = (
            dict(request_params(recording.case.stream, WINDOW))[n] for n in ("start", "end")
        )
        counts = ", ".join(
            f"{name}={count}" for name, count in recording.rows_per_respondent.items()
        )
        print(
            f"{recording.case.name}: pages={len(recording.pages)} rows: {counts}; "
            f"requested {start}..{end}, returned {recording.first_period}..{recording.last_period}"
        )
    responses = sum(len(recording.pages) for recording in recordings)
    print(f"API key not found (raw, URL-encoded, base64) in any of {responses} responses")
    print(f"Written to {out_dir}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
