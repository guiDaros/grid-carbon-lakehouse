"""Fixture recorder (specs/002, D-35, AC-24): respx, fake key, no network.

The bodies are hand-written: they test the recorder, not EIA behaviour.
"""

import base64
import json
from collections.abc import Callable, Iterator
from pathlib import Path
from urllib.parse import quote

import httpx
import pytest
import record_eia_fixtures as recorder
import respx
from pydantic import SecretStr

FAKE_KEY = "fake-eia-key/+=0000"
SECRET = SecretStr(FAKE_KEY)

Row = dict[str, str]
Respond = Callable[[httpx.Request], httpx.Response]

ROWS: dict[str, list[Row]] = {
    "region-data": [
        {"period": f"2025-01-15T{hour}", "respondent": respondent, "type": series, "value": "1"}
        for hour in ("19", "20", "21")
        for respondent in ("CISO", "ERCO")
        for series in ("D", "DF", "NG")
    ],
    "fuel-type-data": [
        {"period": f"2025-01-15T{hour}", "respondent": respondent, "fueltype": fuel, "value": "1"}
        for hour in ("19", "20", "21")
        for respondent in ("CISO", "ERCO")
        for fuel in ("NG", "SUN", "WND")
    ],
    "interchange-data": [
        {"period": f"2025-01-15T{hour}", "fromba": fromba, "toba": toba, "value": "1"}
        for hour in ("19", "20", "21")
        for fromba in ("CISO", "ERCO")
        for toba in ("XXXX", "YYYY")
    ],
}


def route_of(request: httpx.Request) -> str:
    return request.url.path.split("/")[-3]


def matching_rows(request: httpx.Request) -> list[Row]:
    """The rows of the route that pass the request's facet filters."""
    rows = ROWS[route_of(request)]
    for facet in ("respondent", "type", "fromba"):
        wanted = request.url.params.get_list(f"facets[{facet}][]")
        if wanted:
            rows = [row for row in rows if row[facet] in wanted]
    return rows


def page_of(request: httpx.Request, rows: list[Row]) -> httpx.Response:
    offset, length = (int(request.url.params[name]) for name in ("offset", "length"))
    body = {"response": {"total": str(len(rows)), "data": rows[offset : offset + length]}}
    # Trailing spaces and no final newline: the bytes must be saved unchanged.
    return httpx.Response(200, content=json.dumps(body).encode() + b"  \r\n ")


def serve(request: httpx.Request) -> httpx.Response:
    return page_of(request, matching_rows(request))


@pytest.fixture
def router() -> Iterator[respx.MockRouter]:
    with respx.mock(assert_all_mocked=True, assert_all_called=False) as mock:
        yield mock


def mock_eia(router: respx.MockRouter, side_effect: Respond = serve) -> respx.Route:
    return router.get(host="api.eia.gov").mock(side_effect=side_effect)


def run(out_dir: Path, sleeps: list[float] | None = None) -> tuple[recorder.Recording, ...]:
    pauses = sleeps if sleeps is not None else []
    with httpx.Client() as client:
        return recorder.record(SECRET, client, out_dir, sleep=pauses.append)


def failure(out_dir: Path) -> str:
    with pytest.raises(recorder.RecorderError) as caught:
        run(out_dir)
    assert not out_dir.exists()
    assert FAKE_KEY not in str(caught.value)
    return str(caught.value)


def test_records_bodies_unchanged_and_parameters_without_the_key(
    router: respx.MockRouter, tmp_path: Path
) -> None:
    route = mock_eia(router)
    out_dir = tmp_path / "eia"

    sleeps: list[float] = []
    recordings = run(out_dir, sleeps)

    sent = [call.request for call in route.calls]
    bodies = [call.response.content for call in route.calls]
    assert all(request.url.params["api_key"] == FAKE_KEY for request in sent)
    assert sleeps == [1.0] * len(sent)
    written = [
        (out_dir / f"{recording.case.name}_p{number}.json").read_bytes()
        for recording in recordings
        for number in range(1, len(recording.pages) + 1)
    ]
    assert written == bodies

    params_files = sorted(out_dir.glob("*.params.json"))
    assert len(params_files) == len(sent)
    for path in out_dir.iterdir():
        assert FAKE_KEY.encode() not in path.read_bytes()
        assert b"api_key" not in path.read_bytes()
    saved = json.loads((out_dir / "interchange_data_p1.params.json").read_bytes())
    assert saved["route"] == "interchange-data"
    assert ["facets[fromba][]", "CISO"] in saved["params"]


@pytest.mark.parametrize(
    ("case", "route_name", "per_respondent"),
    [
        ("fuel_type_data_paged", "fuel-type-data", 9),  # 18 rows, 10 per page
        ("interchange_data_paged", "interchange-data", 6),  # 12 rows, 10 per page
    ],
)
def test_paged_cases_use_a_small_length(
    router: respx.MockRouter, tmp_path: Path, case: str, route_name: str, per_respondent: int
) -> None:
    route = mock_eia(router)

    recordings = {recording.case.name: recording for recording in run(tmp_path / "eia")}

    paged = recordings[case]
    assert len(paged.pages) == 2
    offsets = [
        call.request.url.params["offset"]
        for call in route.calls
        if route_of(call.request) == route_name and call.request.url.params["length"] == "10"
    ]
    assert offsets == ["0", "10"]
    assert paged.rows_per_respondent == {"CISO": per_respondent, "ERCO": per_respondent}
    assert (paged.first_period, paged.last_period) == ("2025-01-15T19", "2025-01-15T21")
    unpaged = recordings[case.removesuffix("_paged")]
    assert paged.rows_per_respondent == unpaged.rows_per_respondent


def test_forecast_is_recorded_by_its_own_request(router: respx.MockRouter, tmp_path: Path) -> None:
    route = mock_eia(router)
    run(tmp_path / "eia")
    types = [call.request.url.params.get_list("facets[type][]") for call in route.calls]
    assert types.count(["DF"]) == 1
    assert types.count(["D", "NG"]) == 1


@pytest.mark.parametrize("route_name", ["region-data", "fuel-type-data", "interchange-data"])
@pytest.mark.parametrize("silent", ["CISO", "ERCO"])
def test_zero_rows_for_a_route_and_respondent_fails_and_writes_nothing(
    router: respx.MockRouter, tmp_path: Path, route_name: str, silent: str
) -> None:
    def respond(request: httpx.Request) -> httpx.Response:
        rows = matching_rows(request)
        if route_of(request) == route_name:
            rows = [row for row in rows if silent not in row.values()]
        return page_of(request, rows)

    mock_eia(router, respond)

    assert f"zero rows for {route_name}/{silent}" in failure(tmp_path / "eia")


def test_no_rows_at_all_fails(router: respx.MockRouter, tmp_path: Path) -> None:
    mock_eia(router, lambda request: page_of(request, []))
    assert "zero rows" in failure(tmp_path / "eia")


ECHOES = {
    "raw": FAKE_KEY.encode(),
    "url-encoded": quote(FAKE_KEY, safe="").encode(),
    "base64-0": base64.b64encode(FAKE_KEY.encode()),
    "base64-1": base64.b64encode(f"x{FAKE_KEY}&a".encode()),
    "base64-2": base64.b64encode(f"xy{FAKE_KEY}&a".encode()),
}


@pytest.mark.parametrize("echo", ECHOES.values(), ids=ECHOES.keys())
@pytest.mark.parametrize("status", [200, 403])
def test_echoed_key_fails_and_writes_nothing(
    router: respx.MockRouter, tmp_path: Path, echo: bytes, status: int
) -> None:
    """The echo is in the last request, after every other case was fetched."""

    def respond(request: httpx.Request) -> httpx.Response:
        last = route_of(request) == "interchange-data" and request.url.params["offset"] == "10"
        if last:
            return httpx.Response(status, content=b'{"request": "' + echo + b'"}')
        return serve(request)

    mock_eia(router, respond)

    assert "echoes the API key" in failure(tmp_path / "eia")


def test_key_in_the_parameters_to_be_saved_is_refused() -> None:
    with pytest.raises(recorder.RecorderError, match="parameters to be saved"):
        recorder._serialise_params(recorder.CASES[0], (("note", FAKE_KEY),), SECRET)


def test_row_outside_the_filter_fails(router: respx.MockRouter, tmp_path: Path) -> None:
    """As if EIA ignored the `fromba` facet and returned every balancing authority."""

    def respond(request: httpx.Request) -> httpx.Response:
        rows = matching_rows(request)
        if route_of(request) == "interchange-data":
            rows = [*rows, {**rows[0], "fromba": "OTHER"}]
        return page_of(request, rows)

    mock_eia(router, respond)

    assert "does not match the fromba filter" in failure(tmp_path / "eia")


def test_fewer_rows_than_total_fails(router: respx.MockRouter, tmp_path: Path) -> None:
    def respond(request: httpx.Request) -> httpx.Response:
        offset = int(request.url.params["offset"])
        data = matching_rows(request)[:1] if offset == 0 else []
        return httpx.Response(200, json={"response": {"total": 5, "data": data}})

    mock_eia(router, respond)

    assert "received 1 rows, total says 5" in failure(tmp_path / "eia")


@pytest.mark.parametrize("route_name", ["fuel-type-data", "interchange-data"])
def test_paged_case_that_fits_one_page_fails(
    router: respx.MockRouter, tmp_path: Path, route_name: str
) -> None:
    def respond(request: httpx.Request) -> httpx.Response:
        rows = matching_rows(request)
        if route_of(request) == route_name:
            # One row per respondent: far fewer than a page.
            rows = list({row.get("respondent", row.get("fromba")): row for row in rows}.values())
        return page_of(request, rows)

    mock_eia(router, respond)

    message = failure(tmp_path / "eia")
    assert f"{route_name.replace('-', '_')}_paged: expected at least 2 pages" in message


@pytest.mark.parametrize(
    "body", [b"not json", b"[]", b'{"response": {}}', b'{"response": {"total": 1, "data": [1]}}']
)
def test_unexpected_body_fails(router: respx.MockRouter, tmp_path: Path, body: bytes) -> None:
    mock_eia(router, lambda request: httpx.Response(200, content=body))
    assert "unexpected response" in failure(tmp_path / "eia")


def test_too_large_a_file_fails(
    router: respx.MockRouter, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    mock_eia(router)
    monkeypatch.setattr(recorder, "MAX_FILE_BYTES", 100)
    assert "larger than" in failure(tmp_path / "eia")


def test_existing_files_are_not_overwritten(router: respx.MockRouter, tmp_path: Path) -> None:
    route = mock_eia(router)
    old = tmp_path / "eia" / "old.json"
    old.parent.mkdir()
    old.write_bytes(b"{}")

    with pytest.raises(recorder.RecorderError, match="not empty"):
        run(old.parent)

    assert not route.called
    assert list(old.parent.iterdir()) == [old]


def test_main_reports_success_without_the_key(
    router: respx.MockRouter,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    mock_eia(router)
    monkeypatch.setenv("EIA_API_KEY", FAKE_KEY)

    assert recorder.main(tmp_path / "eia", sleep=lambda seconds: None) == 0

    output = "".join(capsys.readouterr())
    assert "requested 2025-01-15T19..2025-01-15T21" in output
    assert "API key not found" in output
    assert FAKE_KEY not in output


def test_main_error_hides_the_url_and_the_key(
    router: respx.MockRouter,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    def respond(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError(f"cannot reach {request.url}", request=request)

    mock_eia(router, respond)
    monkeypatch.setenv("EIA_API_KEY", FAKE_KEY)

    assert recorder.main(tmp_path / "eia", sleep=lambda seconds: None) == 1

    output = "".join(capsys.readouterr())
    assert "request failed (ConnectError)" in output
    assert "api_key" not in output
    assert "fake-eia-key" not in output


@pytest.mark.parametrize("value", [None, "", "short", "has a space inside"])
def test_main_without_a_usable_key_makes_no_request(
    router: respx.MockRouter,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    value: str | None,
) -> None:
    route = mock_eia(router)
    # `.env` must not be read: the unit conftest runs each test inside `tmp_path`.
    (tmp_path / ".env").write_text(f"EIA_API_KEY={FAKE_KEY}\n", encoding="utf-8")
    if value is not None:
        monkeypatch.setenv("EIA_API_KEY", value)

    assert recorder.main(tmp_path / "eia") == 1
    assert not route.called
