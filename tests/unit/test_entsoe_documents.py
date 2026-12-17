"""ENTSO-E body classification (specs/003, T3): pure, hand-built bodies.

The acknowledgement shape was observed by the T4 recorder on 2026-12-16 (D-30): the two recorded
acknowledgements are classified below. The deliberate "bad request" came back as HTTP 200 + 999,
the same shape as no data, so it classifies as no data too.
"""

from pathlib import Path

import pytest

from gridcarbon.sources.entsoe.documents import (
    ACKNOWLEDGEMENT_ROOT,
    Document,
    DocumentError,
    Kind,
    classify,
    require_utf8,
)

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "entsoe"


@pytest.mark.parametrize(
    "case", ["no_data_actual_load_de_lu_2017", "bad_request_actual_load_invalid_domain"]
)
def test_the_recorded_acknowledgements_are_no_data(case: str) -> None:
    body = (FIXTURES / f"{case}.xml").read_bytes()

    assert classify(body) == Document(Kind.NO_DATA, ACKNOWLEDGEMENT_ROOT)


@pytest.mark.parametrize("case", ["actual_load_de_lu", "day_ahead_price_fr"])
def test_a_recorded_data_document_is_data_with_its_root(case: str) -> None:
    document = classify((FIXTURES / f"{case}.xml").read_bytes())

    assert document.kind is Kind.DATA
    assert document.root in {"GL_MarketDocument", "Publication_MarketDocument"}


def acknowledgement(*codes: str, namespace: str = "") -> bytes:
    reasons = "".join(f"<Reason><code>{code}</code><text>x</text></Reason>" for code in codes)
    root = "Acknowledgement_MarketDocument"
    return f"<{root}{namespace}>{reasons}</{root}>".encode()


def test_an_acknowledgement_with_code_999_is_no_data() -> None:
    assert classify(acknowledgement("999")) == Document(Kind.NO_DATA, ACKNOWLEDGEMENT_ROOT)


def test_a_namespaced_acknowledgement_is_recognised_by_local_name() -> None:
    body = acknowledgement("999", namespace=' xmlns="urn:iec62325.351:tc57wg16:451-1:ack:1:0"')

    assert classify(body).kind is Kind.NO_DATA


def test_code_whitespace_is_ignored() -> None:
    body = (
        b"<Acknowledgement_MarketDocument><Reason><code> 999\n</code></Reason>"
        b"</Acknowledgement_MarketDocument>"
    )

    assert classify(body).kind is Kind.NO_DATA


@pytest.mark.parametrize(
    "body",
    [
        acknowledgement("400"),
        acknowledgement("999", "400"),
        acknowledgement(),
        b"<Acknowledgement_MarketDocument><Reason><text>x</text></Reason></Acknowledgement_MarketDocument>",
        b"<Acknowledgement_MarketDocument/>",
    ],
)
def test_any_other_acknowledgement_fails(body: bytes) -> None:
    with pytest.raises(DocumentError, match="not a no-data answer"):
        classify(body)


def test_a_999_outside_an_acknowledgement_is_data() -> None:
    body = b"<GL_MarketDocument><Reason><code>999</code></Reason></GL_MarketDocument>"

    assert classify(body) == Document(Kind.DATA, "GL_MarketDocument")


@pytest.mark.parametrize("root", ["GL_MarketDocument", "Publication_MarketDocument", "Other"])
def test_any_other_root_is_data_and_names_its_root(root: str) -> None:
    body = f'<{root} xmlns="urn:x"><TimeSeries/></{root}>'.encode()

    assert classify(body) == Document(Kind.DATA, root)


@pytest.mark.parametrize(
    ("body", "message"),
    [
        (b"\xff\xfe<a/>", "UTF-8"),
        (b"<a><b></a>", "well-formed"),
        (b"", "well-formed"),
        (b"<GL_MarketDocument><TimeSeries>", "well-formed"),
        (b"<html><body>Bad gateway", "well-formed"),
    ],
)
def test_a_body_that_cannot_be_read_fails(body: bytes, message: str) -> None:
    with pytest.raises(DocumentError, match=message):
        classify(body)


# --- probes (design.md "XML parsing") -----------------------------------------

BILLION_LAUGHS = (
    b'<?xml version="1.0"?><!DOCTYPE lolz ['
    b'<!ENTITY a "aaaaaaaaaa">'
    b'<!ENTITY b "&a;&a;&a;&a;&a;&a;&a;&a;&a;&a;">'
    b'<!ENTITY c "&b;&b;&b;&b;&b;&b;&b;&b;&b;&b;">'
    b'<!ENTITY d "&c;&c;&c;&c;&c;&c;&c;&c;&c;&c;">'
    b"]><lolz>&d;</lolz>"
)
EXTERNAL_ENTITY = (
    b'<?xml version="1.0"?><!DOCTYPE x [<!ENTITY e SYSTEM "file:///etc/passwd">]><x>&e;</x>'
)
EXTERNAL_DTD = b'<?xml version="1.0"?><!DOCTYPE x SYSTEM "http://example.invalid/x.dtd"><x/>'


@pytest.mark.parametrize("body", [BILLION_LAUGHS, EXTERNAL_ENTITY, EXTERNAL_DTD])
def test_a_doctype_is_refused_before_parsing(body: bytes) -> None:
    with pytest.raises(DocumentError, match="DOCTYPE"):
        classify(body)


def test_a_doctype_hidden_behind_an_acknowledgement_root_is_refused() -> None:
    body = b'<!DOCTYPE a [<!ENTITY e "999">]>' + acknowledgement("999")

    with pytest.raises(DocumentError, match="DOCTYPE"):
        classify(body)


def test_the_error_holds_no_body_content() -> None:
    with pytest.raises(DocumentError) as caught:
        classify(b"<secret-in-body><b></secret-in-body>")

    assert "secret" not in str(caught.value)
    assert caught.value.__cause__ is None
    assert caught.value.__context__ is None


def test_require_utf8_returns_the_text_or_fails_with_fixed_text() -> None:
    assert require_utf8("<a>é</a>".encode()) == "<a>é</a>"
    with pytest.raises(DocumentError, match=r"^body is not valid UTF-8$") as caught:
        require_utf8(b"<a>\xff</a>")
    assert caught.value.__cause__ is None
    assert caught.value.__context__ is None
