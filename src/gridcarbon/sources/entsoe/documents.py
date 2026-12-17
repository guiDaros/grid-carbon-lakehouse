"""Classify an ENTSO-E HTTP 200 body: data or "no data" (specs/003, T3; FR-10, D-22, D-26).

Pure. `D-n` refers to `specs/003-entsoe-ingestion/requirements.md`. Called after the body is in
bronze, so a refusal here fails the chunk and keeps the evidence. Only HTTP 200 bodies reach it:
the client raises for every other status, so HTTP 400 with reason code 999 (wrong parameters) is a
failed request and can never be classified as "no data" (AC-40).

OBSERVED (T4 recorder, 2026-12-16; D-30, `docs/sources.md`): a no-data answer is HTTP 200, root
`Acknowledgement_MarketDocument`, one `Reason` with `code` 999 (`no_data_actual_load_de_lu_2017`).
An unknown EIC code returns the same shape (`bad_request_actual_load_invalid_domain`), so this
module cannot tell "no data" from a wrong code; the end-of-run check (D-17, D-23) is what notices.
HTTP 400 with code 999 was not observed; the client raises for it before this module is called.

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
# Reason code of "no matching data" (D-26; observed, D-30).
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


def require_utf8(body: bytes) -> str:
    """`body` decoded as strict UTF-8; `DocumentError` (fixed text) if it is not (D-22)."""
    try:
        return body.decode("utf-8")
    except UnicodeDecodeError:
        pass
    raise DocumentError("body is not valid UTF-8")


def parse_root(body: bytes) -> ET.Element:
    """The root element of `body`, after the refusals every reader of a body needs.

    Raises `DocumentError` for a body that is not UTF-8, holds a `DOCTYPE` or is not well-formed
    XML. Fixed messages only: neither the body nor the parser's message is quoted.
    """
    text = require_utf8(body)
    if "<!DOCTYPE" in text:
        raise DocumentError("body holds a DOCTYPE")
    try:
        # S314: a body with a DOCTYPE was refused above, so Expat has no entity to expand.
        root = ET.fromstring(body)  # noqa: S314
    except ET.ParseError:
        root = None
    if root is None:
        raise DocumentError("body is not well-formed XML")
    return root


def local_name(tag: str) -> str:
    """An element's name without its `{namespace}` prefix."""
    return tag.rsplit("}", 1)[-1]


def classify(body: bytes) -> Document:
    """`NO_DATA` for an acknowledgement whose every reason code is 999, else `DATA`.

    `DATA` means "a well-formed document that is not an acknowledgement", not "valid data": the
    expected root, curves and `Period`s are checked by the parser. Raises `DocumentError` for a
    body that is not UTF-8, holds a `DOCTYPE`, is not well-formed XML, or is an acknowledgement
    that is not a "no data" answer (no reason, or any other code).
    """
    root = parse_root(body)
    name = local_name(root.tag)
    if name != ACKNOWLEDGEMENT_ROOT:
        return Document(Kind.DATA, name)
    codes = _reason_codes(root)
    if not codes or any(code != NO_DATA_CODE for code in codes):
        raise DocumentError("acknowledgement is not a no-data answer")
    return Document(Kind.NO_DATA, name)


def _reason_codes(root: ET.Element) -> list[str | None]:
    """The `code` of every `Reason`, whitespace stripped; None for a `Reason` without one."""
    codes: list[str | None] = []
    for reason in root.iter():
        if local_name(reason.tag) != "Reason":
            continue
        values = [(c.text or "").strip() for c in reason if local_name(c.tag) == "code"]
        codes.append(values[0] if values else None)
    return codes
