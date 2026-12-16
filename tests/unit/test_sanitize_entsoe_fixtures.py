"""ENTSO-E fixture sanitizer (specs/003, D-27): hand-written XML, no network."""

import base64
import json
import re
import xml.etree.ElementTree as ET
from pathlib import Path

import pytest
import sanitize_entsoe_fixtures as sanitizer

FAKE_TOKEN = "fake/entsoe+token=000000"  # noqa: S105 - a test value

LOAD = b"""<?xml version="1.0" encoding="UTF-8"?>
<GL_MarketDocument xmlns="urn:example:doc:1">
  <type>A65</type>
  <TimeSeries>
    <mRID>1</mRID>
    <curveType>A01</curveType>
    <Period>
      <timeInterval><start>2026-12-14T00:00Z</start><end>2026-12-14T04:00Z</end></timeInterval>
      <resolution>PT60M</resolution>
      <Point><position>1</position><quantity>48213</quantity></Point>
      <Point><position>2</position><quantity>47990</quantity></Point>
      <Point><position>3</position><quantity>0</quantity></Point>
      <Point><position>4</position><quantity>7</quantity></Point>
    </Period>
  </TimeSeries>
</GL_MarketDocument>
"""
PRICE = b"""<Publication_MarketDocument xmlns="urn:example:doc:2">
  <TimeSeries>
    <currency_Unit.name>EUR</currency_Unit.name>
    <Period>
      <resolution>PT15M</resolution>
      <Point><position>1</position><price.amount>-12.50</price.amount></Point>
      <Point><position>2</position><price.amount>85.12</price.amount></Point>
      <Point><position>3</position><price.amount>+3.4</price.amount></Point>
    </Period>
  </TimeSeries>
  <TimeSeries>
    <Period>
      <Point><position>1</position><price.amount >  101.5 </price.amount ></Point>
    </Period>
  </TimeSeries>
</Publication_MarketDocument>
"""
ACKNOWLEDGEMENT = (
    b'<Acknowledgement_MarketDocument xmlns="urn:example:ack:1">'
    b"<Reason><code>999</code><text>No matching data</text></Reason>"
    b"</Acknowledgement_MarketDocument>"
)
META = json.dumps({"case": "x", "http_status": 200}, indent=2).encode() + b"\n"


def values(data: bytes) -> list[str]:
    return [m["text"].decode() for m in sanitizer._VALUE.finditer(data)]


def shape(text: str) -> str:
    """The format of a number: sign, integer digits, decimals (digits abstracted)."""
    return re.sub(r"\d", "9", text)


def comparable(data: bytes) -> list[tuple[str, dict[str, str], str, str]]:
    root = ET.fromstring(data)  # noqa: S314 - hand-written test XML
    out = []
    for element in root.iter():
        name = element.tag.rsplit("}", 1)[-1]
        text = "" if name in sanitizer.VALUE_ELEMENTS else (element.text or "")
        out.append((element.tag, dict(element.attrib), text, element.tail or ""))
    return out


@pytest.mark.parametrize("document", [LOAD, PRICE], ids=["load", "price"])
def test_format_of_every_value_is_preserved(document: bytes) -> None:
    output, count = sanitizer.sanitize_document("case", document)

    before, after = values(document), values(output)
    assert count == len(before) == len(after) > 0
    assert [shape(text) for text in after] == [shape(text) for text in before]
    assert after != before


def test_signs_decimals_and_surrounding_whitespace_are_kept() -> None:
    output, _ = sanitizer.sanitize_document("case", PRICE)

    after = values(output)
    assert re.fullmatch(r"-\d\d\.\d\d", after[0])
    assert re.fullmatch(r"\d\d\.\d\d", after[1])
    assert re.fullmatch(r"\+\d\.\d", after[2])
    assert re.fullmatch(r"  \d\d\d\.\d ", after[3])
    assert b"<price.amount >" in output
    assert b"</price.amount >" in output


def test_same_input_gives_the_same_bytes() -> None:
    assert sanitizer.sanitize_document("case", LOAD) == sanitizer.sanitize_document("case", LOAD)


def test_another_case_name_gives_other_values() -> None:
    assert sanitizer.sanitize_document("a", LOAD)[0] != sanitizer.sanitize_document("b", LOAD)[0]


@pytest.mark.parametrize("document", [LOAD, PRICE], ids=["load", "price"])
def test_structure_is_unchanged_apart_from_the_values(document: bytes) -> None:
    output, _ = sanitizer.sanitize_document("case", document)

    assert comparable(output) == comparable(document)
    assert sanitizer._skeleton(output) == sanitizer._skeleton(document)
    first_line = document.split(b"\n", 1)[0]
    assert output.split(b"\n", 1)[0] == first_line


def test_no_original_value_is_left_in_a_value_element() -> None:
    output, _ = sanitizer.sanitize_document("case", LOAD)

    originals = {text.strip() for text in values(LOAD)}
    for old, new in zip(values(LOAD), values(output), strict=True):
        assert new.strip() != old.strip()
    # The long values are not among the originals anywhere in the file.
    assert not {text for text in values(output) if len(text) >= 3} & originals
    sanitizer.verify_sanitized("case", LOAD, output)


def test_the_check_fails_on_a_value_left_unchanged() -> None:
    output, _ = sanitizer.sanitize_document("case", LOAD)
    leaked = output.replace(values(output)[0].encode(), b"48213", 1)

    with pytest.raises(sanitizer.SanitizeError, match="unchanged"):
        sanitizer.verify_sanitized("case", LOAD, leaked)


def test_the_check_fails_on_a_long_original_moved_to_another_element() -> None:
    output, _ = sanitizer.sanitize_document("case", LOAD)
    moved = output.replace(values(output)[1].encode(), b"48213", 1)

    with pytest.raises(sanitizer.SanitizeError, match="still among the originals"):
        sanitizer.verify_sanitized("case", LOAD, moved)


def test_the_check_fails_on_a_change_outside_the_values() -> None:
    output, _ = sanitizer.sanitize_document("case", LOAD)

    with pytest.raises(sanitizer.SanitizeError, match="outside the values"):
        sanitizer.verify_sanitized("case", LOAD, output.replace(b"PT60M", b"PT30M"))


def test_a_document_without_values_is_copied_as_received() -> None:
    assert sanitizer.sanitize_document("ack", ACKNOWLEDGEMENT) == (ACKNOWLEDGEMENT, 0)


@pytest.mark.parametrize("bad", [b"1e5", b"NaN", b"", b"1,5", b"&#49;"])
def test_a_value_that_is_not_a_plain_number_fails_without_quoting_it(bad: bytes) -> None:
    document = b"<D><TimeSeries><quantity>" + bad + b"</quantity></TimeSeries></D>"

    with pytest.raises(sanitizer.SanitizeError, match="plain decimal") as caught:
        sanitizer.sanitize_document("case", document)
    assert bad.decode() not in str(caught.value) or bad == b""


def test_a_doctype_is_refused() -> None:
    with pytest.raises(sanitizer.SanitizeError, match="DOCTYPE"):
        sanitizer.sanitize_document("case", b"<!DOCTYPE x><D/>")


def write_raw(raw: Path, **cases: bytes) -> None:
    raw.mkdir(parents=True)
    for name, body in cases.items():
        (raw / f"{name}.xml").write_bytes(body)
        (raw / f"{name}.meta.json").write_bytes(META)


def test_folder_run_writes_sanitized_files_and_meta(tmp_path: Path) -> None:
    raw, out = tmp_path / "raw", tmp_path / "out"
    write_raw(raw, load=LOAD, ack=ACKNOWLEDGEMENT)

    code = sanitizer.main(raw, out)

    assert code == 0
    assert sorted(path.name for path in out.iterdir()) == [
        "ack.meta.json",
        "ack.xml",
        "load.meta.json",
        "load.xml",
    ]
    assert (out / "ack.xml").read_bytes() == ACKNOWLEDGEMENT
    assert (out / "load.xml").read_bytes() == sanitizer.sanitize_document("load", LOAD)[0]
    meta = json.loads((out / "load.meta.json").read_bytes())
    assert meta == {"case": "x", "http_status": 200, "sanitized": True}
    assert (raw / "load.xml").read_bytes() == LOAD  # the source is never touched


def test_non_empty_output_folder_is_refused(tmp_path: Path) -> None:
    raw, out = tmp_path / "raw", tmp_path / "out"
    write_raw(raw, load=LOAD)
    out.mkdir()
    (out / "old.xml").write_bytes(b"old")

    assert sanitizer.main(raw, out) == 1
    assert [path.name for path in out.iterdir()] == ["old.xml"]


@pytest.mark.parametrize("missing", ["load.meta.json", "load.xml"])
def test_a_case_with_a_missing_file_writes_nothing(tmp_path: Path, missing: str) -> None:
    raw, out = tmp_path / "raw", tmp_path / "out"
    write_raw(raw, load=LOAD, other=PRICE)
    (raw / missing).unlink()

    assert sanitizer.main(raw, out) == 1
    assert not out.exists()


def test_an_unknown_file_in_the_raw_folder_writes_nothing(tmp_path: Path) -> None:
    raw, out = tmp_path / "raw", tmp_path / "out"
    write_raw(raw, load=LOAD)
    (raw / "notes.txt").write_bytes(b"x")

    assert sanitizer.main(raw, out) == 1
    assert not out.exists()


def test_missing_or_empty_raw_folder_fails(tmp_path: Path) -> None:
    assert sanitizer.main(tmp_path / "raw", tmp_path / "out") == 1
    (tmp_path / "raw").mkdir()
    assert sanitizer.main(tmp_path / "raw", tmp_path / "out") == 1


def test_a_bad_value_in_one_file_writes_nothing(tmp_path: Path) -> None:
    raw, out = tmp_path / "raw", tmp_path / "out"
    write_raw(raw, a_load=LOAD, b_bad=b"<D><TimeSeries><quantity>x</quantity></TimeSeries></D>")

    assert sanitizer.main(raw, out) == 1
    assert not out.exists()


ECHOES = {
    "raw": FAKE_TOKEN.encode(),
    "base64": base64.b64encode(FAKE_TOKEN.encode()),
}


@pytest.mark.parametrize("echo", ECHOES.values(), ids=ECHOES.keys())
def test_token_in_an_output_byte_fails_and_writes_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, echo: bytes
) -> None:
    raw, out = tmp_path / "raw", tmp_path / "out"
    write_raw(raw, load=LOAD.replace(b"<type>A65</type>", b"<type>" + echo + b"</type>"))
    monkeypatch.setenv(sanitizer.ENV_VARIABLE, FAKE_TOKEN)

    assert sanitizer.main(raw, out) == 1
    assert not out.exists()


def test_token_check_runs_when_set_and_is_reported_skipped_when_not(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    raw = tmp_path / "raw"
    write_raw(raw, load=LOAD)

    monkeypatch.setenv(sanitizer.ENV_VARIABLE, FAKE_TOKEN)
    assert sanitizer.main(raw, tmp_path / "out1") == 0
    assert "Token not found" in capsys.readouterr().out

    monkeypatch.delenv(sanitizer.ENV_VARIABLE)
    assert sanitizer.main(raw, tmp_path / "out2") == 0
    assert "Token check SKIPPED" in capsys.readouterr().out


def test_short_token_in_the_environment_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "raw"
    write_raw(raw, load=LOAD)
    monkeypatch.setenv(sanitizer.ENV_VARIABLE, "abc")

    assert sanitizer.main(raw, tmp_path / "out") == 1


def test_defaults_point_at_the_raw_and_committed_folders() -> None:
    assert sanitizer.RAW_DIR.name == "entsoe-raw"
    assert sanitizer.OUT_DIR.name == "entsoe"
