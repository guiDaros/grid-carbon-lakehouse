"""Open-Meteo fixture recorder (specs/004, T4, D-14, D-17): respx, no network.

The bodies are hand-written from the documented shape: they test the recorder, not Open-Meteo.
"""

import json
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest
import record_openmeteo_fixtures as recorder
import respx

NOW = datetime(2026, 12, 21, 9, 30, tzinfo=UTC)
Respond = Callable[[httpx.Request], httpx.Response]


def data(request: httpx.Request, value: float | None = 1.0) -> httpx.Response:
    names = request.url.params["hourly"].split(",")
    hourly: dict[str, object] = {name: [value] for name in names}
    hourly["time"] = [request.url.params["start_hour"]]
    return httpx.Response(200, content=json.dumps({"hourly": hourly}, indent=1).encode())


def serve(request: httpx.Request) -> httpx.Response:
    if request.url.params["hourly"] == "not_a_variable":
        return httpx.Response(400, json={"error": True, "reason": "unknown variable"})
    return data(request)


@pytest.fixture
def router() -> Iterator[respx.MockRouter]:
    with respx.mock(assert_all_mocked=True, assert_all_called=False) as mock:
        yield mock


def record(out_dir: Path, sleeps: list[float] | None = None) -> tuple[recorder.Result, ...]:
    waits = [] if sleeps is None else sleeps
    with httpx.Client() as client:
        return recorder.record(client, out_dir, now=NOW, sleep=waits.append)


def test_bodies_are_written_as_received_one_request_per_second(
    router: respx.MockRouter, tmp_path: Path
) -> None:
    sent: list[bytes] = []

    def answer(request: httpx.Request) -> httpx.Response:
        response = serve(request)
        sent.append(response.content)
        return response

    router.get().mock(side_effect=answer)
    sleeps: list[float] = []

    results = record(tmp_path / "out", sleeps)

    assert [(tmp_path / "out" / f"{r.case.name}.json").read_bytes() for r in results] == sent
    assert len(sent) == len(list((tmp_path / "out").glob("*.meta.json"))) == 30
    assert sleeps == [1.0] * 30
    assert all(result.as_expected for result in results)
    meta = json.loads((tmp_path / "out" / "forecast_fr.meta.json").read_text(encoding="utf-8"))
    params = dict(meta["params"])
    assert meta["url"] == "https://api.open-meteo.com/v1/forecast"
    assert (params["start_hour"], params["end_hour"]) == ("2026-12-18T09:00", "2026-12-23T09:00")
    assert "wind_speed_100m" in params["hourly"]


@pytest.mark.parametrize(
    "probe_answer",
    [
        lambda request: httpx.Response(400, json={"error": True, "reason": "no such variable"}),
        lambda request: data(request, None),
    ],
    ids=["refused", "only-null"],
)
def test_without_wind_100m_on_the_forecast_api_every_other_case_asks_for_120m(
    router: respx.MockRouter, tmp_path: Path, probe_answer: Respond
) -> None:
    def answer(request: httpx.Request) -> httpx.Response:
        if request.url.params["hourly"] == "wind_speed_100m":
            return probe_answer(request)
        return serve(request)

    router.get().mock(side_effect=answer)

    results = record(tmp_path / "out")

    for result in results[1:-1]:
        assert "wind_speed_120m" in result.case.variables
        assert "wind_speed_100m" not in result.case.variables


@pytest.mark.parametrize(
    "failure",
    [
        httpx.Response(429),
        httpx.Response(200, json={"hourly": {"time": []}}),
        httpx.ConnectError("refused"),
    ],
    ids=["429", "no-data", "transport"],
)
def test_one_failed_case_writes_nothing_and_is_not_retried(
    router: respx.MockRouter, tmp_path: Path, failure: httpx.Response | Exception
) -> None:
    calls: list[str] = []

    def answer(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.params["latitude"])
        if len(calls) == 4:
            if isinstance(failure, Exception):
                raise failure
            return failure
        return serve(request)

    router.get().mock(side_effect=answer)

    with pytest.raises(recorder.RecorderError):
        record(tmp_path / "out")

    assert len(calls) == 4
    assert not (tmp_path / "out").exists()


def test_a_file_over_the_cap_writes_nothing(
    router: respx.MockRouter, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    router.get().mock(side_effect=serve)
    monkeypatch.setattr(recorder, "MAX_FILE_BYTES", 10)

    with pytest.raises(recorder.RecorderError, match="over 10"):
        record(tmp_path / "out")

    assert not (tmp_path / "out").exists()


def test_a_folder_that_is_not_empty_is_refused_before_any_request(
    router: respx.MockRouter, tmp_path: Path
) -> None:
    (tmp_path / "old.json").write_bytes(b"{}")

    with pytest.raises(recorder.RecorderError, match="not empty"):
        record(tmp_path)

    assert not router.calls


def test_an_accepted_invalid_request_is_reported_and_exits_2(
    router: respx.MockRouter, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    router.get().mock(side_effect=data)

    status = recorder.main(tmp_path / "out", sleep=lambda _: None, clock=lambda: NOW)

    assert status == 2
    assert "NOT AS EXPECTED: bad_request_unknown_variable" in capsys.readouterr().out
