"""ENTSO-E fixture recorder (specs/003, T4, AC-25): respx, a fake token, no network.

The bodies are hand-written from the documented shape: they test the recorder, not ENTSO-E.
"""

import base64
import json
import xml.etree.ElementTree as ET
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import quote

import httpx
import pytest
import record_entsoe_fixtures as recorder
import respx
from pydantic import SecretStr

FAKE_TOKEN = "fake/entsoe+token=000000"  # noqa: S105 - a test value
SECRET = SecretStr(FAKE_TOKEN)
NOW = datetime(2026, 12, 15, 9, 30, tzinfo=UTC)

Respond = Callable[[httpx.Request], httpx.Response]

DATA = b"""<?xml version="1.0" encoding="UTF-8"?>
<GL_MarketDocument xmlns="urn:example:doc:1">
  <type>A75</type>
  <process.processType>A16</process.processType>
  <TimeSeries>
    <mRID>1</mRID>
    <businessType>A01</businessType>
    <inBiddingZone_Domain.mRID codingScheme="A01">10Y1001A1001A82H</inBiddingZone_Domain.mRID>
    <MktPSRType><psrType>B16</psrType></MktPSRType>
    <curveType>A01</curveType>
    <Period>
      <timeInterval><start>2026-12-14T00:00Z</start><end>2026-12-14T02:00Z</end></timeInterval>
      <resolution>PT60M</resolution>
      <Point><position>1</position><quantity>5</quantity></Point>
    </Period>
  </TimeSeries>
  <TimeSeries>
    <mRID>2</mRID>
    <businessType>A01</businessType>
    <outBiddingZone_Domain.mRID codingScheme="A01">10Y1001A1001A82H</outBiddingZone_Domain.mRID>
    <MktPSRType><psrType>B10</psrType></MktPSRType>
    <curveType>A03</curveType>
    <Period>
      <timeInterval><start>2026-12-14T00:00Z</start><end>2026-12-14T01:00Z</end></timeInterval>
      <resolution>PT15M</resolution>
      <Point><position>1</position><quantity>5</quantity></Point>
      <Point><position>2</position><quantity>6</quantity></Point>
      <Point><position>3</position><quantity>7</quantity></Point>
      <Point><position>4</position><quantity>8</quantity></Point>
    </Period>
  </TimeSeries>
</GL_MarketDocument>
"""
EMPTY = b'<GL_MarketDocument xmlns="urn:example:doc:1"><type>A75</type></GL_MarketDocument>'


def acknowledgement(code: str = "999") -> bytes:
    return (
        b'<Acknowledgement_MarketDocument xmlns="urn:example:ack:1">'
        b"<Reason><code>" + code.encode() + b"</code><text>No matching data</text></Reason>"
        b"</Acknowledgement_MarketDocument>"
    )


def serve(request: httpx.Request) -> httpx.Response:
    headers = {"Content-Type": "text/xml"}
    params = request.url.params
    if params.get("outBiddingZone_Domain") == "NOT-AN-EIC":
        return httpx.Response(400, content=acknowledgement(), headers=headers)
    if params["periodStart"].startswith("2017"):
        return httpx.Response(200, content=acknowledgement(), headers=headers)
    return httpx.Response(200, content=DATA, headers=headers)


@pytest.fixture
def router() -> Iterator[respx.MockRouter]:
    with respx.mock(assert_all_mocked=True, assert_all_called=False) as mock:
        yield mock


def mock_entsoe(router: respx.MockRouter, side_effect: Respond = serve) -> respx.Route:
    return router.get(host="web-api.tp.entsoe.eu").mock(side_effect=side_effect)


def run(out_dir: Path, sleeps: list[float] | None = None) -> tuple[recorder.Result, ...]:
    pauses = sleeps if sleeps is not None else []
    with httpx.Client() as client:
        return recorder.record(SECRET, client, out_dir, now=NOW, sleep=pauses.append)


def failure(out_dir: Path) -> str:
    with pytest.raises(recorder.RecorderError) as caught:
        run(out_dir)
    assert not out_dir.exists()
    assert FAKE_TOKEN not in str(caught.value)
    return str(caught.value)


def is_case(request: httpx.Request, name: str) -> bool:
    """Whether `request` is the one of case `name` (by its parameters)."""
    case = next(case for case in recorder.build_cases(NOW) if case.name == name)
    params = request.url.params
    return (
        params["documentType"] == case.dataset.document_type
        and params["periodStart"] == case.window.start.strftime("%Y%m%d%H%M")
        and params["periodEnd"] == case.window.end.strftime("%Y%m%d%H%M")
        and case.zone.eic in params.get_list(case.dataset.domain_params[0])
    )


def test_cases_cover_what_t4_asks_for() -> None:
    cases = {case.name: case for case in recorder.build_cases(NOW)}
    pairs = {
        (case.dataset.document_type, case.zone.name)
        for case in cases.values()
        if case.expect is recorder.Expect.DATA and case.window.end == NOW.replace(hour=0, minute=0)
    }
    assert pairs == {(dt, zone) for dt in ("A75", "A65", "A44") for zone in ("DE-LU", "FR", "ES")}
    yesterday = cases["generation_by_type_fr"].window
    assert (yesterday.start, yesterday.end) == (
        datetime(2026, 12, 14, tzinfo=UTC),
        datetime(2026, 12, 15, tzinfo=UTC),
    )
    tomorrow = cases["day_ahead_price_de_lu_with_tomorrow"].window
    assert tomorrow.end == datetime(2026, 12, 17, tzinfo=UTC)
    assert cases["no_data_actual_load_de_lu_2017"].expect is recorder.Expect.NO_DATA
    assert cases["bad_request_actual_load_invalid_domain"].expect is recorder.Expect.BAD_REQUEST
    assert not cases["size_probe_generation_by_type_de_lu_7d"].saved
    assert len({case.name for case in cases.values()}) == len(cases)
    dst = cases["dst_actual_load_de_lu"].window
    assert (dst.end - dst.start).total_seconds() == 25 * 3600


def test_records_bodies_unchanged_and_metadata_without_the_token(
    router: respx.MockRouter, tmp_path: Path
) -> None:
    route = mock_entsoe(router)
    out_dir = tmp_path / "entsoe"

    sleeps: list[float] = []
    results = run(out_dir, sleeps)

    sent = [call.request for call in route.calls]
    assert len(sent) == len(results)
    assert all(request.url.params["securityToken"] == FAKE_TOKEN for request in sent)
    assert sleeps == [1.0] * len(sent)  # one request per second, no retry

    saved = [result for result in results if result.case.saved]
    assert len(list(out_dir.iterdir())) == 2 * len(saved) == 2 * (len(results) - 1)
    for result in saved:
        assert (out_dir / f"{result.case.name}.xml").read_bytes() == result.body
    for path in out_dir.iterdir():
        assert FAKE_TOKEN.encode() not in path.read_bytes()
        assert b"securityToken" not in path.read_bytes()
    assert not (out_dir / "size_probe_generation_by_type_de_lu_7d.xml").exists()

    meta = json.loads((out_dir / "bad_request_actual_load_invalid_domain.meta.json").read_bytes())
    assert meta["http_status"] == 400
    assert meta["content_type"] == "text/xml"
    assert meta["expect"] == "bad_request"
    assert ["outBiddingZone_Domain", "NOT-AN-EIC"] in meta["params"]
    assert all(result.as_expected for result in results)


def test_non_empty_output_folder_is_refused_before_any_request(
    router: respx.MockRouter, tmp_path: Path
) -> None:
    route = mock_entsoe(router)
    out_dir = tmp_path / "entsoe"
    out_dir.mkdir()
    (out_dir / "old.xml").write_bytes(b"old")

    with pytest.raises(recorder.RecorderError, match="not empty"):
        run(out_dir)

    assert route.call_count == 0
    assert [path.name for path in out_dir.iterdir()] == ["old.xml"]


def test_empty_output_folder_is_accepted(router: respx.MockRouter, tmp_path: Path) -> None:
    mock_entsoe(router)
    out_dir = tmp_path / "entsoe"
    out_dir.mkdir()
    run(out_dir)
    assert any(out_dir.iterdir())


ECHOES = {
    "raw": FAKE_TOKEN.encode(),
    "url-encoded": quote(FAKE_TOKEN, safe="").encode(),
    "base64-0": base64.b64encode(FAKE_TOKEN.encode()),
    "base64-1": base64.b64encode(f"x{FAKE_TOKEN}&a".encode()),
    "base64-2": base64.b64encode(f"xy{FAKE_TOKEN}&a".encode()),
    "urlsafe-base64": base64.urlsafe_b64encode(FAKE_TOKEN.encode()),
}


@pytest.mark.parametrize("echo", ECHOES.values(), ids=ECHOES.keys())
@pytest.mark.parametrize(
    ("case_name", "status"),
    [
        ("generation_by_type_de_lu", 200),
        ("bad_request_actual_load_invalid_domain", 400),
        ("no_data_actual_load_de_lu_2017", 200),
        ("size_probe_generation_by_type_de_lu_7d", 200),
        ("generation_by_type_de_lu", 403),
    ],
)
def test_echoed_token_fails_and_writes_nothing(
    router: respx.MockRouter, tmp_path: Path, echo: bytes, case_name: str, status: int
) -> None:
    def respond(request: httpx.Request) -> httpx.Response:
        if is_case(request, case_name):
            return httpx.Response(status, content=b"<Echo>" + echo + b"</Echo>")
        return serve(request)

    mock_entsoe(router, respond)

    assert "echoes the token" in failure(tmp_path / "entsoe")


def test_token_in_a_response_header_fails_and_writes_nothing(
    router: respx.MockRouter, tmp_path: Path
) -> None:
    def respond(request: httpx.Request) -> httpx.Response:
        response = serve(request)
        response.headers["Location"] = f"https://example.invalid/?securityToken={FAKE_TOKEN}"
        return response

    mock_entsoe(router, respond)

    assert "echoes the token" in failure(tmp_path / "entsoe")


def test_token_in_the_metadata_to_be_saved_is_refused() -> None:
    case = recorder.build_cases(NOW)[0]
    with pytest.raises(recorder.RecorderError, match="metadata to be saved"):
        recorder._serialise_meta(case, (("note", FAKE_TOKEN),), 200, "text/xml", "", SECRET)


def test_a_file_over_the_size_cap_fails_and_writes_nothing(
    router: respx.MockRouter, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    mock_entsoe(router)
    monkeypatch.setattr(recorder, "MAX_FILE_BYTES", len(DATA) - 1)

    assert "generation_by_type_de_lu.xml" in failure(tmp_path / "entsoe")


def test_files_over_the_total_cap_fail_and_write_nothing(
    router: respx.MockRouter, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    mock_entsoe(router)
    monkeypatch.setattr(recorder, "MAX_TOTAL_BYTES", 10 * len(DATA))

    assert "the files total" in failure(tmp_path / "entsoe")


def test_limits_stay_well_under_the_hook_limit() -> None:
    assert recorder.MAX_FILE_BYTES <= 300_000
    assert recorder.MAX_TOTAL_BYTES <= 1_500_000


@pytest.mark.parametrize(
    "body",
    [EMPTY, acknowledgement(), b"not xml", b"<a><!DOCTYPE x></a>", b"\xff\xfe"],
    ids=["zero-timeseries", "acknowledgement", "not-xml", "doctype", "not-utf8"],
)
def test_data_case_without_timeseries_fails_and_writes_nothing(
    router: respx.MockRouter, tmp_path: Path, body: bytes
) -> None:
    def respond(request: httpx.Request) -> httpx.Response:
        if is_case(request, "actual_load_es"):
            return httpx.Response(200, content=body)
        return serve(request)

    mock_entsoe(router, respond)

    message = failure(tmp_path / "entsoe")
    assert "actual_load_es" in message


@pytest.mark.parametrize("status", [400, 401, 429, 500, 302])
def test_data_case_with_another_status_fails_without_a_retry(
    router: respx.MockRouter, tmp_path: Path, status: int
) -> None:
    def respond(request: httpx.Request) -> httpx.Response:
        if is_case(request, "day_ahead_price_fr"):
            return httpx.Response(status, content=acknowledgement())
        return serve(request)

    route = mock_entsoe(router, respond)

    message = failure(tmp_path / "entsoe")
    assert f"HTTP {status}" in message
    failing = [call for call in route.calls if is_case(call.request, "day_ahead_price_fr")]
    assert len(failing) == 1


def test_a_transport_error_fails_with_its_class_name_only(
    router: respx.MockRouter, tmp_path: Path
) -> None:
    def respond(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError(f"cannot reach {request.url}")

    mock_entsoe(router, respond)

    message = failure(tmp_path / "entsoe")
    assert "ConnectError" in message
    assert "securityToken" not in message
    assert "cannot reach" not in message


@pytest.mark.parametrize(
    ("status", "body", "note"),
    [
        (200, DATA, "expected HTTP 400, got 200"),
        (400, DATA, "expected an acknowledgement"),
        (404, acknowledgement(), "expected HTTP 400, got 404"),
        (400, acknowledgement("400"), "expected an acknowledgement"),
    ],
)
def test_bad_request_case_not_as_expected_is_recorded_and_reported(
    router: respx.MockRouter, tmp_path: Path, status: int, body: bytes, note: str
) -> None:
    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.params.get("outBiddingZone_Domain") == "NOT-AN-EIC":
            return httpx.Response(status, content=body)
        return serve(request)

    mock_entsoe(router, respond)
    out_dir = tmp_path / "entsoe"

    results = run(out_dir)

    unexpected = [result for result in results if not result.as_expected]
    assert [result.case.name for result in unexpected] == ["bad_request_actual_load_invalid_domain"]
    assert note in unexpected[0].note
    assert (out_dir / "bad_request_actual_load_invalid_domain.xml").read_bytes() == body


@pytest.mark.parametrize(
    ("status", "body", "note"),
    [
        (200, DATA, "expected an acknowledgement"),
        (400, acknowledgement(), "expected HTTP 200, got 400"),
        (200, acknowledgement("401"), "expected an acknowledgement"),
    ],
)
def test_no_data_case_not_as_expected_is_recorded_and_reported(
    router: respx.MockRouter, tmp_path: Path, status: int, body: bytes, note: str
) -> None:
    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.params["periodStart"].startswith("2017"):
            return httpx.Response(status, content=body)
        return serve(request)

    mock_entsoe(router, respond)

    results = run(tmp_path / "entsoe")

    unexpected = [result for result in results if not result.as_expected]
    assert [result.case.name for result in unexpected] == ["no_data_actual_load_de_lu_2017"]
    assert note in unexpected[0].note


def test_summary_reports_what_the_open_questions_ask() -> None:
    summary = recorder.summarise(ET.fromstring(DATA))  # noqa: S314 - hand-written test XML

    assert summary.root == "GL_MarketDocument"
    assert (summary.series, summary.points) == (2, 5)
    assert summary.resolutions == {"PT60M": 1, "PT15M": 1}
    assert summary.curve_types == {"A01": 1, "A03": 1}
    assert summary.domain_usage == {
        "inBiddingZone_Domain.mRID": 1,
        "outBiddingZone_Domain.mRID": 1,
    }
    assert summary.domain_values["inBiddingZone_Domain.mRID"] == ("10Y1001A1001A82H",)
    assert summary.discriminators["MktPSRType/psrType"] == "B10, B16"
    assert summary.discriminators["businessType"] == "A01"
    assert summary.discriminators["mRID"] == "1, 2"
    assert summary.header["type"] == "A75"
    assert summary.header["TimeSeries"] == ""
    assert (summary.first_start, summary.last_end) == ("2026-12-14T00:00Z", "2026-12-14T02:00Z")
    # Hourly Period of two hours with one point; the 15-minute one is complete.
    assert summary.short_periods == 1


def test_summary_sanitises_response_text() -> None:
    root = ET.fromstring(  # noqa: S314 - hand-written test XML
        "<D><TimeSeries><note>a\u202e[31m b\n</note></TimeSeries></D>"
    )

    assert recorder.summarise(root).discriminators["note"] == "a??31m b"


def test_main_prints_a_report_without_the_token(
    router: respx.MockRouter,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    mock_entsoe(router)
    monkeypatch.setenv("ENTSOE_API_TOKEN", FAKE_TOKEN)

    code = recorder.main(tmp_path / "entsoe", sleep=lambda _: None, clock=lambda: NOW)

    captured = capsys.readouterr()
    assert code == 0
    assert FAKE_TOKEN not in captured.out + captured.err
    assert "generation_by_type_de_lu: HTTP 200" in captured.out
    assert "Token not found" in captured.out


def test_main_exits_2_when_an_expected_failure_comes_back_differently(
    router: respx.MockRouter,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    mock_entsoe(router, lambda request: httpx.Response(200, content=DATA))
    monkeypatch.setenv("ENTSOE_API_TOKEN", FAKE_TOKEN)

    code = recorder.main(tmp_path / "entsoe", sleep=lambda _: None, clock=lambda: NOW)

    out = capsys.readouterr().out
    assert code == 2
    assert "NOT AS EXPECTED" in out
    assert (tmp_path / "entsoe" / "no_data_actual_load_de_lu_2017.xml").exists()


@pytest.mark.parametrize("value", ["", "short", "has space in it", "tab\tin-it-token"])
def test_main_refuses_a_missing_or_malformed_token(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], value: str
) -> None:
    monkeypatch.setenv("ENTSOE_API_TOKEN", value)

    code = recorder.main(tmp_path / "entsoe", sleep=lambda _: None, clock=lambda: NOW)

    assert code == 1
    assert value not in capsys.readouterr().err or value == ""
    assert not (tmp_path / "entsoe").exists()


def test_main_failure_prints_no_token_and_exits_1(
    router: respx.MockRouter,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    mock_entsoe(
        router, lambda request: httpx.Response(200, content=b"<E>" + FAKE_TOKEN.encode() + b"</E>")
    )
    monkeypatch.setenv("ENTSOE_API_TOKEN", FAKE_TOKEN)

    code = recorder.main(tmp_path / "entsoe", sleep=lambda _: None, clock=lambda: NOW)

    captured = capsys.readouterr()
    assert code == 1
    assert FAKE_TOKEN not in captured.out + captured.err
    assert "nothing written" in captured.err
    assert not (tmp_path / "entsoe").exists()


def test_default_output_is_the_git_ignored_raw_folder() -> None:
    assert recorder.FIXTURES_DIR.parts[-3:] == ("tests", "fixtures", "entsoe-raw")
    gitignore = (recorder.FIXTURES_DIR.parents[2] / ".gitignore").read_text(encoding="utf-8")
    assert "tests/fixtures/entsoe-raw/" in gitignore.splitlines()
