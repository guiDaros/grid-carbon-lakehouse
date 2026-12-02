"""Credentials check: one minimal authenticated request per source (FR-2, AC-4).

Both sources take their key as a query parameter, and httpx exceptions can quote the
request URL. A result is therefore built only from fixed text, the HTTP status code and
exception class names: never from an exception message or a response body.
`raise_for_status()` is not used, so no URL-bearing `HTTPStatusError` is created.

One attempt per source, without retries: a retry would hide a flaky source and slow
the check down. A transient failure shows as FAIL; run the command again.
"""

import json
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from enum import StrEnum

# Only the root element is read. Python 3.12's expat does not resolve external
# entities and limits entity expansion, and the body comes from a fixed HTTPS host.
from xml.etree.ElementTree import Element, ParseError, XMLPullParser

import httpx
from pydantic import SecretStr

from gridcarbon.config import ConfigError, Settings
from gridcarbon.logging import REDACTED
from gridcarbon.storage import Source

# ENTSO-E took 17.6 s to answer an unauthenticated probe; 10 s timed out in 2 of 4 real runs.
TIMEOUT_SECONDS = 30.0

UNEXPECTED_RESPONSE = "unexpected response"
ENTSOE_ACKNOWLEDGEMENT = "authenticated, but acknowledgement returned"

EIA_URL = "https://api.eia.gov/v2/electricity/rto/region-data/data/"
# One hour of California ISO demand, at most one row, from a long-published period.
EIA_PARAMS: Mapping[str, str] = {
    "frequency": "hourly",
    "data[0]": "value",
    "facets[respondent][]": "CISO",
    "facets[type][]": "D",
    "start": "2025-01-01T00",
    "end": "2025-01-01T01",
    "length": "1",
}

ENTSOE_URL = "https://web-api.tp.entsoe.eu/api"
# One hour of actual total load for the Netherlands (the request verified in docs/sources.md).
ENTSOE_PARAMS: Mapping[str, str] = {
    "documentType": "A65",
    "processType": "A16",
    "outBiddingZone_Domain": "10YNL----------L",
    "periodStart": "202501010000",
    "periodEnd": "202501010100",
}


class Status(StrEnum):
    OK = "OK"
    FAIL = "FAIL"
    MISSING = "MISSING"


@dataclass(frozen=True)
class CheckResult:
    source: Source
    status: Status
    reason: str

    @property
    def ok(self) -> bool:
        return self.status is Status.OK


@dataclass(frozen=True)
class SourceCheck:
    """How to check one source: the request, where its key comes from, what counts as OK."""

    source: Source
    label: str
    url: str
    params: Mapping[str, str]
    key_param: str
    configured_key: Callable[[Settings], SecretStr | None]
    require_key: Callable[[Settings], SecretStr]
    # Reason for failure of a 200 response, or None if it counts as OK.
    body_failure: Callable[[bytes], str | None]


def _eia_body_failure(content: bytes) -> str | None:
    try:
        # `object`: json.loads returns Any; the shape is checked below.
        body: object = json.loads(content)
    except ValueError:  # JSONDecodeError and UnicodeDecodeError
        return UNEXPECTED_RESPONSE
    if isinstance(body, dict) and isinstance(body.get("response"), dict) and "error" not in body:
        return None
    return UNEXPECTED_RESPONSE


def _entsoe_body_failure(content: bytes) -> str | None:
    root = _xml_root_name(content)
    if root == "GL_MarketDocument":
        return None
    if root == "Acknowledgement_MarketDocument":
        return ENTSOE_ACKNOWLEDGEMENT
    return UNEXPECTED_RESPONSE


def _xml_root_name(content: bytes) -> str | None:
    """Local name of the document's root element, or None if it is not well-formed XML."""
    parser: XMLPullParser[Element] = XMLPullParser(events=("start",))
    try:
        parser.feed(content)
        parser.close()
    except ParseError:
        return None
    # typeshed types an event as one of several tuple shapes; a "start" event's last
    # item is the element.
    for event in parser.read_events():
        element = event[-1]
        if isinstance(element, Element):
            return element.tag.rpartition("}")[2]
    return None


EIA = SourceCheck(
    source=Source.EIA,
    label="EIA",
    url=EIA_URL,
    params=EIA_PARAMS,
    key_param="api_key",
    configured_key=lambda settings: settings.eia_api_key,
    require_key=lambda settings: settings.require_eia_api_key(),
    body_failure=_eia_body_failure,
)

ENTSOE = SourceCheck(
    source=Source.ENTSOE,
    label="ENTSO-E",
    url=ENTSOE_URL,
    params=ENTSOE_PARAMS,
    key_param="securityToken",
    configured_key=lambda settings: settings.entsoe_api_token,
    require_key=lambda settings: settings.require_entsoe_api_token(),
    body_failure=_entsoe_body_failure,
)

SOURCE_CHECKS = (EIA, ENTSOE)


def status_failure(status_code: int) -> str | None:
    """Reason for failure of an HTTP status, or None for 200."""
    if status_code == httpx.codes.OK:
        return None
    if status_code in (httpx.codes.UNAUTHORIZED, httpx.codes.FORBIDDEN):
        label = "rejected"
    elif status_code == httpx.codes.TOO_MANY_REQUESTS:
        label = "rate limited"
    elif 500 <= status_code <= 599:
        label = "server error"
    else:
        label = "unexpected status"
    return f"{label} (HTTP {status_code})"


def check_source(check: SourceCheck, settings: Settings, client: httpx.Client) -> CheckResult:
    """Make the source's request and report the outcome. Never raises."""
    try:
        key = check.require_key(settings)
    except ConfigError as error:
        # ConfigError messages name the variable and never include its value.
        missing = check.configured_key(settings) is None
        return CheckResult(check.source, Status.MISSING if missing else Status.FAIL, str(error))

    params = {**check.params, check.key_param: key.get_secret_value()}
    try:
        response = client.get(check.url, params=params)
        failure = status_failure(response.status_code) or check.body_failure(response.content)
    except httpx.HTTPError as error:
        failure = f"request failed ({type(error).__name__})"
    except Exception as error:
        # Broad on purpose: this diagnostic command reports any error as FAIL. Left
        # uncaught, the error would reach Typer's traceback, which bypasses log
        # redaction and could quote the URL with the key.
        failure = f"unexpected error ({type(error).__name__})"

    if failure is None:
        return CheckResult(check.source, Status.OK, f"HTTP {httpx.codes.OK}")
    return CheckResult(check.source, Status.FAIL, failure)


def configured_secrets(settings: Settings) -> list[SecretStr]:
    """The source keys that are set, for `mask`."""
    return [key for check in SOURCE_CHECKS if (key := check.configured_key(settings)) is not None]


def mask(text: str, secrets: Iterable[SecretStr]) -> str:
    """Replace every occurrence of each secret's value in `text`.

    Defence in depth for printed output, which does not go through log redaction:
    results never carry a key, but a bare key cannot be recognised by its name.
    """
    for secret in secrets:
        value = secret.get_secret_value()
        if value:
            text = text.replace(value, REDACTED)
    return text


def format_result(check: SourceCheck, result: CheckResult) -> str:
    if result.ok:
        return f"{check.label}: {result.status}"
    return f"{check.label}: {result.status} - {result.reason}"
