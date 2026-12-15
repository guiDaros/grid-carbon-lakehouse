"""Classify an ENTSO-E HTTP 200 body: data or "no data" (specs/003, T3; FR-10, D-22, D-26).

Pure. `D-n` refers to `specs/003-entsoe-ingestion/requirements.md`. Called after the body is in
bronze, so a refusal here fails the chunk and keeps the evidence. Only HTTP 200 bodies reach it:
the client raises for every other status, so HTTP 400 with reason code 999 (wrong parameters) is a
failed request and can never be classified as "no data" (AC-40).

DOCUMENTED, NOT YET OBSERVED: the acknowledgement shape below (root `Acknowledgement_MarketDocument`
with `Reason/code` 999 for "no data") comes from ENTSO-E's help centre (D-26, OQ-3). The T4
recorder observes it.

Hardening (design.md "XML parsing"): the standard library parser, no new dependency. A body with
`<!DOCTYPE` is refused before parsing, which removes entity definitions, so external-entity and
entity-expansion attacks have nothing to act on. Elements are matched by local name, because
namespaces differ per document type and version. The reason text is never read: it comes from the
response.
"""

import xml.etree.ElementTree as ET
from dataclasses import dataclass
from enum import Enum
from typing import Final

ACKNOWLEDGEMENT_ROOT: Final = "Acknowledgement_MarketDocument"
# Documented reason code for "no matching data" (D-26).
NO_DATA_CODE: Final = "999"


class DocumentError(Exception):
    """A body that must fail its chunk. Fixed text only: no body content, no parser message."""


class Kind(Enum):
    DATA = "data"
    NO_DATA = "no_data"


@dataclass(frozen=True)
class Document:
    """What a body is. `root` is the root's local name; the parser (T5) checks it per dataset."""

    kind: Kind
    root: str


def classify(body: bytes) -> Document:
    """`NO_DATA` for an acknowledgement whose every reason code is 999, else `DATA`.

    `DATA` means "a well-formed document that is not an acknowledgement", not "valid data": the
    expected root, curves and `Period`s are checked by the parser. Raises `DocumentError` for a
    body that is not UTF-8, holds a `DOCTYPE`, is not well-formed XML, or is an acknowledgement
    that is not a "no data" answer (no reason, or any other code).
    """
    try:
        text = body.decode("utf-8")
    except UnicodeDecodeError:
        text = None
    if text is None:
        raise DocumentError("body is not valid UTF-8")
    if "<!DOCTYPE" in text:
        raise DocumentError("body holds a DOCTYPE")
    try:
        # S314: a body with a DOCTYPE was refused above, so Expat has no entity to expand.
        root = ET.fromstring(body)  # noqa: S314
    except ET.ParseError:
        root = None
    if root is None:
        raise DocumentError("body is not well-formed XML")
    name = _local(root.tag)
    if name != ACKNOWLEDGEMENT_ROOT:
        return Document(Kind.DATA, name)
    codes = _reason_codes(root)
    if not codes or any(code != NO_DATA_CODE for code in codes):
        raise DocumentError("acknowledgement is not a no-data answer")
    return Document(Kind.NO_DATA, name)


def _local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _reason_codes(root: ET.Element) -> list[str | None]:
    """The `code` of every `Reason`, whitespace stripped; None for a `Reason` without one."""
    codes: list[str | None] = []
    for reason in root.iter():
        if _local(reason.tag) != "Reason":
            continue
        values = [(c.text or "").strip() for c in reason if _local(c.tag) == "code"]
        codes.append(values[0] if values else None)
    return codes
