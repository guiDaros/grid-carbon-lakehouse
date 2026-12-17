"""`gridcarbon ingest entsoe`: arguments, exit codes and what it prints (specs/003, T7b).

FR-1, FR-2, FR-18, NFR-4; AC-2, AC-20, AC-23, AC-32. The run itself is tested in
`test_entsoe_ingest.py`. Mocked HTTP serving the sanitized fixtures, fake token, fake clocks.
"""

import functools
import json
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
import respx
from entsoe_ingest_support import (
    FAKE_TOKEN,
    NO_DATA,
    FakeEntsoe,
    FakeTime,
    load_document,
    table_rows,
)
from typer.testing import CliRunner, Result

from gridcarbon import cli
from gridcarbon.cli import app
from gridcarbon.config import load_settings
from gridcarbon.ops import pipeline_runs_uri
from gridcarbon.sources.entsoe import ingest

runner = CliRunner()

# The recorded day is 2026-12-15; "now" is the 17th at 10:34, so `--end` 2026-12-16 is allowed.
NOW = datetime(2026, 12, 17, 10, 34, 56, tzinfo=UTC)
BACKFILL = ["ingest", "entsoe", "--start", "2026-12-15T00:00Z", "--end", "2026-12-16T00:00Z"]


@pytest.fixture(autouse=True)
def environment(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("GRIDCARBON_STORAGE_URI", str(tmp_path / "lake"))
    monkeypatch.setenv("ENTSOE_API_TOKEN", FAKE_TOKEN)
    time = FakeTime()
    monkeypatch.setattr(
        cli,
        "run_entsoe_ingest",
        functools.partial(ingest.run_ingest, now=lambda: NOW, clock=time.clock, sleep=time.sleep),
    )


@pytest.fixture
def entsoe() -> Iterator[FakeEntsoe]:
    with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        yield FakeEntsoe(router)


def log_lines(result: Result) -> list[dict[str, Any]]:
    """Every output line is JSON on stderr; nothing is printed on stdout."""
    assert result.stdout == ""
    return [json.loads(line) for line in result.stderr.splitlines()]


def assert_no_secret(result: Result) -> None:
    for text in (result.output, result.stderr):
        for needle in (FAKE_TOKEN, "securityToken", "web-api.tp.entsoe.eu", "Traceback"):
            assert needle not in text
        assert '"response"' not in text


def runs() -> list[dict[str, object]]:
    return table_rows(pipeline_runs_uri(load_settings().require_storage_uri()))


def test_a_backfill_exits_zero_and_logs_json_with_one_run_id(entsoe: FakeEntsoe) -> None:
    result = runner.invoke(app, BACKFILL)

    assert result.exit_code == 0
    assert len(entsoe.requests) == 9
    logged = log_lines(result)
    assert logged[-1]["event"] == "ingest run succeeded"
    (run,) = runs()
    assert (run["status"], run["mode"], run["command"]) == (
        "succeeded",
        "backfill",
        "ingest entsoe",
    )
    assert {line["run_id"] for line in logged} == {run["run_id"]}
    assert {line["source"] for line in logged} == {"entsoe"}
    assert_no_secret(result)


def test_a_backfill_logs_the_requested_and_the_effective_window(entsoe: FakeEntsoe) -> None:
    """AC-3: both windows are logged; a regular run has no requested window."""
    result = runner.invoke(app, BACKFILL)

    assert result.exit_code == 0
    chunks = [line for line in log_lines(result) if line["event"] == "chunk ingested"]
    assert len(chunks) == 9
    for line in chunks:
        assert (line["requested_start"], line["requested_end"]) == (
            "2026-12-15T00:00:00+00:00",
            "2026-12-16T00:00:00+00:00",
        )
        assert (line["window_start"], line["window_end"]) == (
            "2026-12-12T00:00:00+00:00",
            "2026-12-16T00:00:00+00:00",
        )

    regular = runner.invoke(app, ["ingest", "entsoe"])

    assert regular.exit_code == 0, regular.stderr
    for line in log_lines(regular):
        assert "requested_start" not in line and "requested_end" not in line


def test_the_quarantine_share_reaches_the_run_summary_and_the_output(entsoe: FakeEntsoe) -> None:
    """AC-14: a chunk over the limit fails the run, naming the dataset, the zone and the share."""
    # 3 invalid points of 40 are 7.5%, above the 5% limit (D-5).
    body = load_document(["1.5"] * 37 + ["bad"] * 3)
    entsoe.override = lambda *_: httpx.Response(200, content=body)

    result = runner.invoke(app, BACKFILL)

    assert result.exit_code == 1
    last = log_lines(result)[-1]
    assert last["error_type"] == "QuarantineShareError"
    (run,) = runs()
    summary = str(run["error_summary"])
    for text in (str(last["error"]), summary):
        assert "actual_load" in text and "DE-LU" in text
        assert "3 of 40" in text and "7.5%" in text and "5%" in text
    assert_no_secret(result)


@pytest.mark.parametrize(
    ("arguments", "message"),
    [
        (["--start", "2026-12-15T00:00Z"], "must be given together"),
        (["--end", "2026-12-16T00:00Z"], "must be given together"),
        (["--start", "yesterday", "--end", "2026-12-16T00:00Z"], "not a valid ISO-8601"),
        (["--start", "2026-12-15T00:30Z", "--end", "2026-12-16T00:00Z"], "hour"),
        (["--start", "2026-12-15T00:00Z", "--end", "2026-12-16T00:30Z"], "hour"),
    ],
)
def test_bad_arguments_exit_one_before_any_request(
    entsoe: FakeEntsoe, arguments: list[str], message: str
) -> None:
    """AC-2: only one bound, an unparseable or an unaligned one."""
    result = runner.invoke(app, ["ingest", "entsoe", *arguments])

    assert result.exit_code == 1
    last = log_lines(result)[-1]
    assert last["event"] == "ingest entsoe failed"
    assert message in last["error"]
    assert entsoe.requests == []
    assert [r["status"] for r in runs()] in ([], ["failed"])  # a planning error is recorded once


def test_an_end_one_hour_past_the_current_hour_fails_and_the_current_hour_is_accepted(
    entsoe: FakeEntsoe,
) -> None:
    """AC-2: `--end` later than now floored to the hour is an error; equal to it is not."""
    current_hour = NOW.replace(minute=0, second=0)
    stamp = "%Y-%m-%dT%H:%MZ"
    start = (current_hour - timedelta(days=1)).strftime(stamp)
    after = (current_hour + timedelta(hours=1)).strftime(stamp)

    late = runner.invoke(app, ["ingest", "entsoe", "--start", start, "--end", after])

    assert late.exit_code == 1
    assert log_lines(late)[-1]["error_type"] == "FutureEndError"
    assert entsoe.requests == []

    equal = runner.invoke(
        app, ["ingest", "entsoe", "--start", start, "--end", current_hour.strftime(stamp)]
    )

    assert equal.exit_code == 0, equal.stderr
    assert len(entsoe.requests) == 9


@pytest.mark.parametrize("variable", ["ENTSOE_API_TOKEN", "GRIDCARBON_STORAGE_URI"])
def test_a_missing_setting_exits_one_and_names_the_variable(
    monkeypatch: pytest.MonkeyPatch, entsoe: FakeEntsoe, variable: str
) -> None:
    monkeypatch.delenv(variable)

    result = runner.invoke(app, BACKFILL)

    assert result.exit_code == 1
    last = log_lines(result)[-1]
    assert last["error_type"] == "ConfigError"
    assert variable in last["error"]
    assert entsoe.requests == []


def test_a_regular_run_without_coverage_exits_one_with_a_clear_message(entsoe: FakeEntsoe) -> None:
    result = runner.invoke(app, ["ingest", "entsoe"])

    assert result.exit_code == 1
    last = log_lines(result)[-1]
    assert last["error_type"] == "MissingCoverageError"
    assert "run a backfill" in last["error"]
    assert entsoe.requests == []
    assert [r["status"] for r in runs()] == ["failed"]


def test_a_regular_run_with_an_empty_pair_exits_one_naming_it(entsoe: FakeEntsoe) -> None:
    """FR-18, AC-20, AC-32: after a backfill, a regular run in which one pair has no data."""
    first = runner.invoke(app, BACKFILL)
    assert first.exit_code == 0
    entsoe.requests.clear()
    entsoe.override = lambda _n, dataset, zone, _r: (
        httpx.Response(200, content=NO_DATA) if (dataset, zone) == ("actual_load", "ES") else None
    )

    result = runner.invoke(app, ["ingest", "entsoe"])

    assert result.exit_code == 1
    # The run logs the failure, and the command repeats it before exiting.
    logged = log_lines(result)
    assert [(line["event"], line["error_type"]) for line in logged[-2:]] == [
        ("ingest run failed", "NoDataError"),
        ("ingest entsoe failed", "NoDataError"),
    ]
    assert logged[-1]["error"].endswith("actual_load/ES")
    # Selected by run id: `started_at` can be equal on a coarse clock and the table has no order.
    by_id = {r["run_id"]: (r["mode"], r["status"]) for r in runs()}
    assert by_id == {
        log_lines(first)[0]["run_id"]: ("backfill", "succeeded"),
        logged[-1]["run_id"]: ("regular", "failed"),
    }
    assert_no_secret(result)


def test_a_transport_error_quoting_the_url_leaks_nothing(entsoe: FakeEntsoe) -> None:
    def refuse(number: int, dataset: str, zone: str, request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError(f"cannot reach {request.url}", request=request)

    entsoe.override = refuse

    result = runner.invoke(app, BACKFILL)

    assert result.exit_code == 1
    assert len(entsoe.requests) == 5  # five attempts, then the run stops
    assert log_lines(result)[-1]["error_type"] == "EntsoeError"
    assert_no_secret(result)
    assert FAKE_TOKEN not in str(runs())


def test_an_unexpected_error_is_reported_by_its_class_only(
    monkeypatch: pytest.MonkeyPatch, entsoe: FakeEntsoe
) -> None:
    def broken(*args: object, **kwargs: object) -> None:
        raise RuntimeError(f"boom https://web-api.tp.entsoe.eu/api?securityToken={FAKE_TOKEN}")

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
        (KeyboardInterrupt, 130, "ingest entsoe interrupted", None),
        (PanicException, 1, "ingest entsoe failed", "PanicException"),
    ],
)
def test_a_base_exception_marks_the_run_failed_and_prints_no_message(
    monkeypatch: pytest.MonkeyPatch,
    entsoe: FakeEntsoe,
    error: type[BaseException],
    exit_code: int,
    event: str,
    error_type: str | None,
) -> None:
    def stop(*args: object, **kwargs: object) -> None:
        raise error(f"boom securityToken={FAKE_TOKEN}")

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
    assert str(run["error_summary"]).startswith(f"run failed: {error.__name__}; stream actual_load")
    assert "boom" not in str(run)


def test_an_unknown_flag_is_a_usage_error_with_exit_code_two(entsoe: FakeEntsoe) -> None:
    result = runner.invoke(app, ["ingest", "entsoe", "--no-such-flag"])

    assert result.exit_code == 2
    assert entsoe.requests == []
    assert runs() == []


def test_an_echoed_token_exits_one_without_printing_it(entsoe: FakeEntsoe) -> None:
    entsoe.override = lambda *_: httpx.Response(200, content=f"<x>{FAKE_TOKEN}</x>".encode())

    result = runner.invoke(app, BACKFILL)

    assert result.exit_code == 1
    assert log_lines(result)[-1]["error_type"] == "TokenEchoError"
    assert_no_secret(result)
