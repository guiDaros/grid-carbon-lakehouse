"""`gridcarbon ingest eia`: arguments, exit codes and what it prints (specs/002, T10a).

AC-10, NFR-3, NFR-4. The run itself is tested in `test_eia_ingest.py`. Mocked HTTP, fake key,
fake clock for the throttle and the backoff.
"""

import functools
import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import httpx
import pytest
import respx
from eia_ingest_support import FAKE_KEY, REGION, FakeEia, FakeTime, recorded, table_rows
from typer.testing import CliRunner, Result

from gridcarbon import cli
from gridcarbon.cli import app
from gridcarbon.config import load_settings
from gridcarbon.ops import pipeline_runs_uri
from gridcarbon.sources.eia import ingest

runner = CliRunner()

# The window of the recorded fixtures, in the past of any real clock.
BACKFILL = ["ingest", "eia", "--start", "2025-01-15T18:00Z", "--end", "2025-01-15T21:00Z"]


@pytest.fixture(autouse=True)
def environment(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("GRIDCARBON_STORAGE_URI", str(tmp_path / "lake"))
    monkeypatch.setenv("EIA_API_KEY", FAKE_KEY)
    time = FakeTime()
    # `run_ingest` hands its own clock and sleep to the client, so they are replaced there.
    monkeypatch.setattr(
        cli, "run_ingest", functools.partial(ingest.run_ingest, clock=time.clock, sleep=time.sleep)
    )


@pytest.fixture
def eia() -> Iterator[FakeEia]:
    with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        fake = FakeEia(router)
        fake.serve = recorded
        yield fake


def log_lines(result: Result) -> list[dict[str, Any]]:
    """Every output line is JSON on stderr; nothing is printed on stdout."""
    assert result.stdout == ""
    return [json.loads(line) for line in result.stderr.splitlines()]


def assert_no_secret(result: Result) -> None:
    for text in (result.output, result.stderr):
        assert FAKE_KEY not in text
        assert "api_key" not in text
        assert "api.eia.gov" not in text
        assert '"response"' not in text
        assert "Traceback" not in text


def runs() -> list[dict[str, object]]:
    return table_rows(pipeline_runs_uri(load_settings().require_storage_uri()))


def test_a_backfill_exits_zero_and_logs_json_with_one_run_id(eia: FakeEia) -> None:
    result = runner.invoke(app, BACKFILL)

    assert result.exit_code == 0
    logged = log_lines(result)
    assert logged[-1]["event"] == "ingest run succeeded"
    (run,) = runs()
    assert {line["run_id"] for line in logged} == {run["run_id"]}
    assert {line["source"] for line in logged} == {"eia"}
    assert_no_secret(result)


@pytest.mark.parametrize(
    ("arguments", "message"),
    [
        (["--start", "2025-01-15T18:00Z"], "must be given together"),
        (["--end", "2025-01-15T18:00Z"], "must be given together"),
        (["--start", "yesterday", "--end", "2025-01-15T18:00Z"], "not a valid ISO-8601"),
    ],
)
def test_bad_arguments_exit_one_before_anything(
    eia: FakeEia, arguments: list[str], message: str
) -> None:
    result = runner.invoke(app, ["ingest", "eia", *arguments])

    assert result.exit_code == 1
    (line,) = log_lines(result)
    assert line["event"] == "ingest eia failed"
    assert message in line["error"]
    assert eia.requests == []
    assert runs() == []


@pytest.mark.parametrize("variable", ["EIA_API_KEY", "GRIDCARBON_STORAGE_URI"])
def test_a_missing_setting_exits_one_and_names_the_variable(
    monkeypatch: pytest.MonkeyPatch, eia: FakeEia, variable: str
) -> None:
    monkeypatch.delenv(variable)

    result = runner.invoke(app, BACKFILL)

    assert result.exit_code == 1
    (line,) = log_lines(result)
    assert line["error_type"] == "ConfigError"
    assert variable in line["error"]
    assert eia.requests == []


def test_a_planning_error_exits_one_with_a_clear_message(eia: FakeEia) -> None:
    result = runner.invoke(app, ["ingest", "eia"])

    assert result.exit_code == 1
    logged = log_lines(result)
    assert logged[-1]["error_type"] == "MissingCoverageError"
    assert "run a backfill" in logged[-1]["error"]
    assert eia.requests == []
    assert [run["status"] for run in runs()] == ["failed"]


def test_a_transport_error_quoting_the_url_leaks_nothing(eia: FakeEia) -> None:
    def refuse(
        route: str, forecast: bool, number: int, request: httpx.Request
    ) -> httpx.Response | None:
        raise httpx.ConnectError(f"cannot reach {request.url}", request=request)

    eia.override = refuse

    result = runner.invoke(app, BACKFILL)

    assert result.exit_code == 1
    assert len(eia.requests) == 5
    last = log_lines(result)[-1]
    assert (last["error_type"], last["error"]) == (
        "EiaError",
        f"EIA {REGION}: request failed (ConnectError)",
    )
    assert_no_secret(result)
    assert FAKE_KEY not in str(runs())


def test_an_unexpected_error_is_reported_by_its_class_only(
    monkeypatch: pytest.MonkeyPatch, eia: FakeEia
) -> None:
    def broken(*args: object, **kwargs: object) -> None:
        raise RuntimeError(f"boom https://api.eia.gov/?api_key={FAKE_KEY} {FAKE_KEY}")

    monkeypatch.setattr(ingest, "merge_silver", broken)

    result = runner.invoke(app, BACKFILL)

    assert result.exit_code == 1
    last = log_lines(result)[-1]
    assert last["error_type"] == "RuntimeError"
    assert "error" not in last
    assert "boom" not in result.output
    assert_no_secret(result)
    assert "boom" not in str(runs())


class PanicException(BaseException):
    """Stands in for pyo3's, which delta-rs raises on a Rust panic: not an `Exception`."""


@pytest.mark.parametrize(
    ("error", "exit_code", "event", "error_type"),
    [
        (KeyboardInterrupt, 130, "ingest eia interrupted", None),
        (PanicException, 1, "ingest eia failed", "PanicException"),
    ],
)
def test_a_base_exception_marks_the_run_failed_and_prints_no_message(
    monkeypatch: pytest.MonkeyPatch,
    eia: FakeEia,
    error: type[BaseException],
    exit_code: int,
    event: str,
    error_type: str | None,
) -> None:
    def stop(*args: object, **kwargs: object) -> None:
        raise error(f"boom https://api.eia.gov/?api_key={FAKE_KEY}")

    monkeypatch.setattr(ingest, "merge_silver", stop)

    result = runner.invoke(app, BACKFILL)

    assert result.exit_code == exit_code
    last = log_lines(result)[-1]
    assert (last["event"], last.get("error_type")) == (event, error_type)
    assert "error" not in last
    assert "boom" not in result.output
    assert_no_secret(result)
    (run,) = runs()
    assert run["status"] == "failed"
    assert str(run["error_summary"]).startswith(f"run failed: {error.__name__}; stream region-data")
    assert "boom" not in str(run)


def test_an_unknown_flag_is_a_usage_error_with_exit_code_two(eia: FakeEia) -> None:
    result = runner.invoke(app, ["ingest", "eia", "--no-such-flag"])

    assert result.exit_code == 2
    assert eia.requests == []
    assert runs() == []


def test_an_echoed_key_exits_one_without_printing_it(eia: FakeEia) -> None:
    eia.override = lambda *args: httpx.Response(200, content=f'"{FAKE_KEY}"'.encode())

    result = runner.invoke(app, BACKFILL)

    assert result.exit_code == 1
    assert log_lines(result)[-1]["error_type"] == "KeyEchoError"
    assert_no_secret(result)
