"""Alerts: each kind, de-duplication, delivery failures and the secrecy of the URL (specs/006).

The webhook is faked with respx; the URL and token below are made up.
"""

import base64
import io
import json
from collections.abc import Iterator
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import quote

import httpx
import pytest
import respx
from deltalake import DeltaTable
from typer.testing import CliRunner

from gridcarbon import alerts, cli, freshness
from gridcarbon.alerts import StepOutcome, after_hourly, after_reap, alerts_uri, note_contention
from gridcarbon.config import Settings, load_settings
from gridcarbon.coverage import Mode
from gridcarbon.delta_io import read_rows
from gridcarbon.freshness import SeriesFreshness, Status
from gridcarbon.gold import publish as gold
from gridcarbon.hourly import HourlyRunError, run_hourly
from gridcarbon.lock import RunLock, run_lock
from gridcarbon.logging import configure_logging, redact
from gridcarbon.ops import PipelineRun, RunStatus, record_run
from gridcarbon.sources.eia import ingest as eia
from gridcarbon.sources.entsoe import ingest as entsoe
from gridcarbon.sources.openmeteo import ingest as openmeteo

TOKEN = "FakeToken-0123456789_abcdefXYZ"  # noqa: S105
URL = f"https://discord.com/api/webhooks/1234567890/{TOKEN}"
NOW = datetime(2026, 12, 28, 12, tzinfo=UTC)
HOUR = timedelta(hours=1)

runner = CliRunner()


@pytest.fixture(autouse=True)
def waits(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """No real sleeping between retries; the waits asked for are kept."""
    asked: list[float] = []
    monkeypatch.setattr("gridcarbon.webhook.time.sleep", asked.append)
    return asked


@pytest.fixture
def settings(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Settings:
    monkeypatch.setenv("GRIDCARBON_STORAGE_URI", str(tmp_path / "lake"))
    monkeypatch.setenv("GRIDCARBON_ALERT_WEBHOOK_URL", URL)
    return load_settings()


@pytest.fixture
def root(settings: Settings) -> str:
    return settings.require_storage_uri()


@pytest.fixture
def discord() -> Iterator[respx.Route]:
    with respx.mock(assert_all_called=False) as mock:
        yield mock.post(URL).mock(return_value=httpx.Response(204))


@pytest.fixture
def stream() -> io.StringIO:
    captured = io.StringIO()
    configure_logging(stream=captured)
    return captured


@pytest.fixture
def series(monkeypatch: pytest.MonkeyPatch) -> dict[str, timedelta]:
    """Replaces the freshness check: zone -> lag of one EIA interchange series."""
    lags: dict[str, timedelta] = {}

    def check(root: str, settings: Settings, *, now: datetime) -> list[SeriesFreshness]:
        sla = timedelta(hours=60)
        return [
            SeriesFreshness(
                "eia",
                "interchange_hourly",
                zone,
                now - lag,
                lag,
                sla,
                Status.FRESH if lag <= sla else Status.STALE,
            )
            for zone, lag in lags.items()
        ]

    monkeypatch.setattr(freshness, "check_freshness", check)
    return lags


def hourly(
    root: str, settings: Settings, at: datetime = NOW, *, failing: str | None = None
) -> None:
    steps = [
        StepOutcome(command, "eia", f"step-{command}", failed=command == failing)
        for command in ("ingest eia", "publish gold")
    ]
    after_hourly(root, settings, run_id="run-1", steps=steps, now=lambda: at)


def texts(route: respx.Route) -> list[str]:
    return [json.loads(call.request.content)["content"] for call in route.calls]


def state(root: str) -> dict[object, dict[str, object]]:
    return {row["alert_key"]: row for row in read_rows(DeltaTable(alerts_uri(root)))}


def version(root: str) -> int:
    return DeltaTable(alerts_uri(root)).version()


def assert_secret_free(*captured: str) -> None:
    for text in captured:
        for secret in (URL, TOKEN):
            assert secret not in text
            assert quote(secret, safe="") not in text
            assert base64.b64encode(secret.encode()).decode().rstrip("=") not in text


# --- each kind and de-duplication -------------------------------------------------------


def test_a_failed_step_is_sent_once_then_after_the_window_then_resolved(
    root: str, settings: Settings, discord: respx.Route, series: dict[str, timedelta]
) -> None:
    hourly(root, settings, failing="ingest eia")
    assert texts(discord) == [
        "[gridcarbon] ALERT | source: eia | series: ingest eia | status: failed"
        " | run: step-ingest eia"
    ]
    body = json.loads(discord.calls[0].request.content)
    assert body["allowed_mentions"] == {"parse": []}

    written = version(root)
    hourly(root, settings, NOW + alerts.REPEAT_AFTER - HOUR, failing="ingest eia")
    assert discord.call_count == 1
    assert version(root) == written  # nothing due: no commit

    hourly(root, settings, NOW + alerts.REPEAT_AFTER, failing="ingest eia")
    assert texts(discord)[-1].startswith("[gridcarbon] STILL OPEN | ")

    hourly(root, settings, NOW + alerts.REPEAT_AFTER + HOUR)
    hourly(root, settings, NOW + alerts.REPEAT_AFTER + 2 * HOUR)
    assert discord.call_count == 3
    assert texts(discord)[-1].startswith(
        "[gridcarbon] RESOLVED | source: eia | series: ingest eia | status: ok"
    )
    row = state(root)["step:ingest eia"]
    assert (row["status"], row["send_error"]) == ("resolved", None)


def test_a_condition_that_returns_after_resolution_is_a_new_alert(
    root: str, settings: Settings, discord: respx.Route, series: dict[str, timedelta]
) -> None:
    for offset, failing in enumerate(["ingest eia", None, "ingest eia"]):
        hourly(root, settings, NOW + offset * HOUR, failing=failing)

    assert [text.split(" | ")[0] for text in texts(discord)] == [
        "[gridcarbon] ALERT",
        "[gridcarbon] RESOLVED",
        "[gridcarbon] ALERT",
    ]
    assert state(root)["step:ingest eia"]["opened_at"] == NOW + 2 * HOUR


def test_a_stale_series_is_alerted_with_its_lag_and_resolved(
    root: str, settings: Settings, discord: respx.Route, series: dict[str, timedelta]
) -> None:
    series.update(CISO=61 * HOUR, MISO=2 * HOUR)
    hourly(root, settings)
    hourly(root, settings, NOW + HOUR)
    series["CISO"] = 3 * HOUR
    hourly(root, settings, NOW + 2 * HOUR)

    assert texts(discord) == [
        "[gridcarbon] ALERT | freshness | 1 series | run: run-1\n"
        "source: eia | series: interchange_hourly/CISO | status: stale | lag: 61.0 h",
        "[gridcarbon] RESOLVED | freshness | 1 series | run: run-1\n"
        "source: eia | series: interchange_hourly/CISO | status: fresh | lag: 3.0 h",
    ]
    assert "freshness:eia/interchange_hourly/MISO" not in state(root)


def test_the_series_of_one_run_share_one_message_per_heading(
    root: str, settings: Settings, discord: respx.Route, series: dict[str, timedelta]
) -> None:
    series.update(CISO=61 * HOUR, ERCO=62 * HOUR, MISO=2 * HOUR)
    hourly(root, settings)
    series.update(CISO=3 * HOUR, MISO=70 * HOUR)
    hourly(root, settings, NOW + HOUR)

    first, *later = texts(discord)
    assert first.splitlines() == [
        "[gridcarbon] ALERT | freshness | 2 series | run: run-1",
        "source: eia | series: interchange_hourly/CISO | status: stale | lag: 61.0 h",
        "source: eia | series: interchange_hourly/ERCO | status: stale | lag: 62.0 h",
    ]
    # One message for what recovered and one for what broke; ERCO, still open, is in neither.
    assert sorted(text.splitlines()[0].split(" | ")[0] for text in later) == [
        "[gridcarbon] ALERT",
        "[gridcarbon] RESOLVED",
    ]
    assert not any("ERCO" in text for text in later)
    statuses = {key: row["status"] for key, row in state(root).items()}
    assert statuses == {
        "freshness:eia/interchange_hourly/CISO": "resolved",
        "freshness:eia/interchange_hourly/ERCO": "open",
        "freshness:eia/interchange_hourly/MISO": "open",
    }


def test_a_long_list_of_series_is_cut_to_the_message_limit(
    root: str, settings: Settings, discord: respx.Route, series: dict[str, timedelta]
) -> None:
    series.update({f"ZONE{number:03}": 61 * HOUR for number in range(60)})
    hourly(root, settings)
    hourly(root, settings, NOW + HOUR)

    (text,) = texts(discord)  # the cut series count as told: nothing more is sent
    header, *lines, last = text.splitlines()
    assert len(text) <= alerts.MAX_MESSAGE_CHARS == 2000
    assert header == "[gridcarbon] ALERT | freshness | 60 series | run: run-1"
    assert last == f"+{60 - len(lines)} more"
    assert len(text) + len(lines[0]) + 1 > alerts.MAX_MESSAGE_CHARS  # as many as fit
    assert {row["last_sent_at"] for row in state(root).values()} == {NOW}


def test_a_grouped_message_that_fails_leaves_every_series_to_be_told(
    root: str, settings: Settings, discord: respx.Route, series: dict[str, timedelta]
) -> None:
    discord.mock(return_value=httpx.Response(404))
    series.update(CISO=61 * HOUR, ERCO=62 * HOUR)
    hourly(root, settings)

    assert {row["send_error"] for row in state(root).values()} == {"HTTP 404"}
    assert {row["last_sent_at"] for row in state(root).values()} == {None}

    discord.mock(return_value=httpx.Response(204))
    hourly(root, settings, NOW + HOUR)

    assert "2 series" in texts(discord)[-1]
    assert {row["send_error"] for row in state(root).values()} == {None}


def test_a_failing_freshness_check_is_itself_an_alert(
    root: str, settings: Settings, discord: respx.Route, monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken(*args: object, **kwargs: object) -> None:
        raise RuntimeError(URL)

    monkeypatch.setattr(freshness, "check_freshness", broken)

    hourly(root, settings)

    (text,) = texts(discord)
    assert "series: check freshness | status: failed" in text
    assert_secret_free(text)


def abandoned(run_id: str, finished: datetime = NOW) -> PipelineRun:
    return PipelineRun(
        run_id=run_id,
        source="eia",
        command="ingest eia",
        mode=Mode.REGULAR,
        status=RunStatus.ABANDONED,
        started_at=finished - 3 * HOUR,
        finished_at=finished,
    )


def test_an_abandoned_run_is_told_once_and_never_resolved(
    root: str, settings: Settings, discord: respx.Route
) -> None:
    record_run(root, settings, abandoned("killed"))

    instants = iter(NOW + offset * HOUR for offset in (0, 1, 30))
    for _ in range(3):
        after_reap(root, settings, now=lambda: next(instants))

    assert texts(discord) == [
        "[gridcarbon] ALERT | source: eia | series: ingest eia | status: abandoned | run: killed"
    ]
    assert state(root)["abandoned:killed"]["status"] == "resolved"


def test_an_abandoned_run_not_delivered_is_retried_even_past_the_lookback(
    root: str, settings: Settings, discord: respx.Route
) -> None:
    record_run(root, settings, abandoned("killed"))
    discord.mock(return_value=httpx.Response(500))
    after_reap(root, settings, now=lambda: NOW)
    assert state(root)["abandoned:killed"]["status"] == "open"

    discord.mock(return_value=httpx.Response(204))
    after_reap(root, settings, now=lambda: NOW + 2 * alerts.ABANDONED_LOOKBACK)

    assert state(root)["abandoned:killed"]["status"] == "resolved"


def test_a_reaped_parent_speaks_for_its_reaped_children(
    root: str, settings: Settings, discord: respx.Route
) -> None:
    parent = replace(abandoned("parent"), source="hourly", command="run hourly")
    record_run(root, settings, parent)
    record_run(root, settings, replace(abandoned("child-1"), parent_run_id="parent"))
    record_run(root, settings, replace(abandoned("child-2"), parent_run_id="parent"))
    # Its parent was not reaped, so it still speaks for itself.
    record_run(root, settings, replace(abandoned("orphan"), parent_run_id="finished"))

    after_reap(root, settings, now=lambda: NOW)
    after_reap(root, settings, now=lambda: NOW + HOUR)

    assert sorted(texts(discord)) == [
        "[gridcarbon] ALERT | source: eia | series: ingest eia | status: abandoned | run: orphan",
        "[gridcarbon] ALERT | source: hourly | series: run hourly | status: abandoned"
        " | run: parent | +2 child runs",
    ]
    assert set(state(root)) == {"abandoned:parent", "abandoned:orphan"}


def test_an_undelivered_parent_keeps_its_child_count_past_the_lookback(
    root: str, settings: Settings, discord: respx.Route
) -> None:
    record_run(root, settings, abandoned("parent"))
    record_run(root, settings, replace(abandoned("child"), parent_run_id="parent"))
    discord.mock(return_value=httpx.Response(404))
    after_reap(root, settings, now=lambda: NOW)

    discord.mock(return_value=httpx.Response(204))
    after_reap(root, settings, now=lambda: NOW + 2 * alerts.ABANDONED_LOOKBACK)

    assert texts(discord)[-1].endswith(" | run: parent | +1 child run")


def test_an_old_abandoned_run_is_not_news(
    root: str, settings: Settings, discord: respx.Route
) -> None:
    record_run(root, settings, abandoned("old", NOW - alerts.ABANDONED_LOOKBACK - HOUR))

    after_reap(root, settings, now=lambda: NOW)

    assert discord.call_count == 0


def refuse(root: str, settings: Settings, run_id: str = "refused") -> None:
    note_contention(root, settings, run_id=run_id, now=lambda: NOW)


def test_contention_alerts_at_the_third_refusal_and_resolves(
    root: str, settings: Settings, discord: respx.Route, series: dict[str, timedelta]
) -> None:
    refuse(root, settings)
    refuse(root, settings)
    assert discord.call_count == 0
    assert state(root)["lock_contention"]["status"] == "pending"

    refuse(root, settings)
    refuse(root, settings)
    assert texts(discord) == [
        "[gridcarbon] ALERT | source: hourly | series: run lock | status: contended | run: refused"
    ]
    assert state(root)["lock_contention"]["occurrences"] == 4

    hourly(root, settings)
    assert texts(discord)[-1].startswith("[gridcarbon] RESOLVED | source: hourly")


def test_a_run_that_gets_the_lock_ends_the_count_without_a_message(
    root: str, settings: Settings, discord: respx.Route, series: dict[str, timedelta]
) -> None:
    refuse(root, settings)
    refuse(root, settings)
    hourly(root, settings)
    refuse(root, settings)
    refuse(root, settings)

    assert discord.call_count == 0
    assert state(root)["lock_contention"]["occurrences"] == 2


def test_the_refused_command_counts_and_still_exits_three(
    root: str, settings: Settings, discord: respx.Route
) -> None:
    with run_lock(root, settings):
        codes = [runner.invoke(cli.app, ["run", "hourly"]).exit_code for _ in range(3)]

    assert codes == [3, 3, 3]
    assert discord.call_count == 1


# --- delivery ---------------------------------------------------------------------------


def test_429_then_success_waits_as_asked(
    root: str,
    settings: Settings,
    discord: respx.Route,
    series: dict[str, timedelta],
    waits: list[float],
) -> None:
    discord.mock(
        side_effect=[
            httpx.Response(429, headers={"Retry-After": "2.5"}),
            httpx.Response(429, headers={"Retry-After": "3600"}),
            httpx.Response(204),
        ]
    )

    hourly(root, settings, failing="ingest eia")

    assert discord.call_count == 3
    assert waits == [2.5, 60.0]
    assert state(root)["step:ingest eia"]["last_sent_at"] == NOW


@pytest.mark.parametrize(
    ("outcome", "failure", "attempts"),
    [
        (httpx.Response(503), "HTTP 503", 5),
        (httpx.ConnectError(f"cannot reach {URL}"), "request failed (ConnectError)", 5),
        (httpx.Response(404), "HTTP 404", 1),
        (httpx.Response(302, headers={"Location": URL}), "HTTP 302", 1),
    ],
)
def test_a_failed_send_is_recorded_and_tried_again_by_the_next_run(
    root: str,
    settings: Settings,
    discord: respx.Route,
    series: dict[str, timedelta],
    stream: io.StringIO,
    outcome: httpx.Response | Exception,
    failure: str,
    attempts: int,
) -> None:
    if isinstance(outcome, Exception):
        discord.mock(side_effect=outcome)
    else:
        discord.mock(return_value=outcome)
    series["CISO"] = 61 * HOUR

    hourly(root, settings, failing="ingest eia")

    # One message was tried; the other was left for later, so a dead webhook costs one.
    assert discord.call_count == attempts
    rows = state(root)
    assert rows["step:ingest eia"]["send_error"] == failure
    assert str(rows["freshness:eia/interchange_hourly/CISO"]["send_error"]).startswith(
        "not attempted"
    )
    assert {row["last_sent_at"] for row in rows.values()} == {None}

    discord.mock(side_effect=None, return_value=httpx.Response(204))
    hourly(root, settings, NOW + HOUR, failing="ingest eia")

    assert discord.call_count == attempts + 2
    assert {row["send_error"] for row in state(root).values()} == {None}
    assert_secret_free(stream.getvalue(), json.dumps(list(state(root).values()), default=str))


def test_a_resolution_not_delivered_is_tried_again(
    root: str, settings: Settings, discord: respx.Route, series: dict[str, timedelta]
) -> None:
    hourly(root, settings, failing="ingest eia")
    discord.mock(return_value=httpx.Response(500))
    hourly(root, settings, NOW + HOUR)
    assert state(root)["step:ingest eia"]["status"] == "open"

    discord.mock(return_value=httpx.Response(204))
    hourly(root, settings, NOW + 2 * HOUR)

    assert state(root)["step:ingest eia"]["status"] == "resolved"


@pytest.mark.parametrize(
    "echo",
    [URL, TOKEN, quote(URL, safe=""), base64.b64encode(TOKEN.encode()).decode()],
    ids=["url", "token", "encoded url", "base64 token"],
)
@pytest.mark.parametrize("status", [200, 400, 429])
def test_a_response_that_holds_the_url_is_a_failure_without_retry(
    root: str,
    settings: Settings,
    discord: respx.Route,
    series: dict[str, timedelta],
    stream: io.StringIO,
    echo: str,
    status: int,
) -> None:
    discord.mock(return_value=httpx.Response(status, text=f"<<{echo}>>"))

    hourly(root, settings, failing="ingest eia")

    assert discord.call_count == 1
    row = state(root)["step:ingest eia"]
    assert row["send_error"] == f"the response holds the webhook URL (HTTP {status})"
    assert_secret_free(stream.getvalue(), json.dumps(row, default=str))


@pytest.mark.parametrize(
    "bad",
    ["http://discord.com/api/webhooks/1/abcdefgh12345678", "https://[half/abcdefgh12345678", "x"],
)
def test_a_malformed_url_fails_the_send_without_being_quoted(
    monkeypatch: pytest.MonkeyPatch, bad: str
) -> None:
    monkeypatch.setenv("GRIDCARBON_ALERT_WEBHOOK_URL", bad)

    result = runner.invoke(cli.app, ["ops", "send-test-alert"])

    assert result.exit_code == 1
    assert "not an https webhook URL" in result.stderr
    assert "abcdefgh12345678" not in result.stderr


@pytest.mark.parametrize(
    ("value", "expected"), [(f"\n {URL}\r\n", URL), ("  \n", None)], ids=["pasted", "blank"]
)
def test_whitespace_around_the_url_is_dropped(
    monkeypatch: pytest.MonkeyPatch, value: str, expected: str | None
) -> None:
    monkeypatch.setenv("GRIDCARBON_ALERT_WEBHOOK_URL", value)

    url = load_settings().alert_webhook_url

    assert (None if url is None else url.get_secret_value()) == expected


def test_the_logging_layer_also_redacts_a_webhook_url() -> None:
    assert TOKEN not in redact(f'{{"error": "POST {URL} failed"}}')


# --- the commands -----------------------------------------------------------------------


@pytest.fixture
def steps_fail(monkeypatch: pytest.MonkeyPatch) -> None:
    """The four steps do nothing, but `ingest eia` fails with a message quoting the URL."""

    def fail(*args: object, **kwargs: object) -> None:
        raise RuntimeError(URL)

    def succeed(*args: object, **kwargs: object) -> None:
        return None

    monkeypatch.setattr(eia, "run_ingest", fail)
    monkeypatch.setattr(entsoe, "run_ingest", succeed)
    monkeypatch.setattr(openmeteo, "run_ingest", succeed)
    monkeypatch.setattr(gold, "publish_gold", succeed)
    monkeypatch.setenv("EIA_API_KEY", "FAKEKEY0123456789abcdef")
    monkeypatch.setenv("ENTSOE_API_TOKEN", "FAKEKEY0123456789abcdef")


def test_run_hourly_alerts_without_its_outcome_depending_on_delivery(
    root: str,
    settings: Settings,
    discord: respx.Route,
    steps_fail: None,
    series: dict[str, timedelta],
    stream: io.StringIO,
) -> None:
    discord.mock(return_value=httpx.Response(500))
    settings = load_settings()

    with pytest.raises(HourlyRunError) as raised:
        run_hourly(root, settings, run_id="hourly-1", lock=RunLock(), now=lambda: NOW)

    assert raised.value.failed == ("ingest eia",)
    assert state(root)["step:ingest eia"]["send_error"] == "HTTP 500"
    events = [json.loads(line)["event"] for line in stream.getvalue().splitlines()]
    assert "alert not sent" in events
    assert_secret_free(stream.getvalue())


def test_a_broken_alert_table_does_not_fail_the_run(
    root: str,
    settings: Settings,
    discord: respx.Route,
    monkeypatch: pytest.MonkeyPatch,
    stream: io.StringIO,
) -> None:
    def broken(*args: object, **kwargs: object) -> None:
        raise RuntimeError(URL)

    monkeypatch.setattr(alerts, "_read", broken)

    hourly(root, settings, failing="ingest eia")

    assert "alerting failed" in stream.getvalue()
    assert_secret_free(stream.getvalue())


def test_without_a_url_alerting_warns_once_and_only_records_freshness(
    monkeypatch: pytest.MonkeyPatch,
    root: str,
    settings: Settings,
    discord: respx.Route,
    series: dict[str, timedelta],
    stream: io.StringIO,
    tmp_path: Path,
) -> None:
    monkeypatch.delenv("GRIDCARBON_ALERT_WEBHOOK_URL")
    unset = load_settings()
    series.update({"CISO": 61 * HOUR, "ERCO": HOUR})

    hourly(root, unset, failing="ingest eia")

    lines = [json.loads(line) for line in stream.getvalue().splitlines()]
    (warning,) = [line for line in lines if line["level"] == "warning"]
    assert "not set" in warning["event"]
    assert discord.call_count == 0
    # The failed step is not recorded: only what the freshness check saw.
    assert set(state(root)) == {"freshness:eia/interchange_hourly/CISO"}
    row = state(root)["freshness:eia/interchange_hourly/CISO"]
    assert (row["status"], row["last_sent_at"], row["send_error"]) == ("open", None, None)

    # The same condition again adds no commit; a recovery closes the row, telling nobody.
    before = version(root)
    hourly(root, unset, NOW + HOUR)
    assert version(root) == before
    series["CISO"] = HOUR
    hourly(root, unset, NOW + 2 * HOUR)
    assert state(root)["freshness:eia/interchange_hourly/CISO"]["status"] == "resolved"
    assert discord.call_count == 0


def test_a_series_recorded_without_a_url_is_told_once_there_is_one(
    monkeypatch: pytest.MonkeyPatch,
    root: str,
    settings: Settings,
    discord: respx.Route,
    series: dict[str, timedelta],
) -> None:
    monkeypatch.delenv("GRIDCARBON_ALERT_WEBHOOK_URL")
    series["CISO"] = 61 * HOUR
    hourly(root, load_settings())

    hourly(root, settings, NOW + HOUR)

    (text,) = texts(discord)
    assert text.startswith("[gridcarbon] ALERT | freshness | 1 series")


def test_without_a_url_contention_and_the_test_message_write_nothing(
    monkeypatch: pytest.MonkeyPatch,
    root: str,
    settings: Settings,
    discord: respx.Route,
    tmp_path: Path,
) -> None:
    monkeypatch.delenv("GRIDCARBON_ALERT_WEBHOOK_URL")
    unset = load_settings()

    refuse(root, unset)
    after_reap(root, unset, now=lambda: NOW)
    result = runner.invoke(cli.app, ["ops", "send-test-alert"])

    assert result.exit_code == 0
    assert "not set" in result.stderr
    assert discord.call_count == 0
    assert not (tmp_path / "lake").exists()


@pytest.mark.parametrize("webhook", [True, False])
def test_run_hourly_always_checks_and_logs_freshness_and_stale_data_does_not_fail_it(
    monkeypatch: pytest.MonkeyPatch,
    root: str,
    settings: Settings,
    discord: respx.Route,
    steps_fail: None,
    series: dict[str, timedelta],
    stream: io.StringIO,
    webhook: bool,
) -> None:
    monkeypatch.setattr(eia, "run_ingest", lambda *args, **kwargs: None)
    if not webhook:
        monkeypatch.delenv("GRIDCARBON_ALERT_WEBHOOK_URL")
    series.update({"CISO": 61 * HOUR, "ERCO": HOUR})

    run_hourly(root, load_settings(), run_id="hourly-1", lock=RunLock(), now=lambda: NOW)

    lines = [json.loads(line) for line in stream.getvalue().splitlines()]
    logged = {
        line["series"]: (line["status"], line["lag_seconds"], line["sla_seconds"], line["run_id"])
        for line in lines
        if line["event"] == "series freshness"
    }
    assert logged == {
        "eia/interchange_hourly/CISO": ("stale", 61 * 3600, 60 * 3600, "hourly-1"),
        "eia/interchange_hourly/ERCO": ("fresh", 3600, 60 * 3600, "hourly-1"),
    }
    assert state(root)["freshness:eia/interchange_hourly/CISO"]["status"] == "open"
    assert discord.call_count == (1 if webhook else 0)
    assert_secret_free(stream.getvalue())


@pytest.mark.parametrize(("status", "code"), [(204, 0), (401, 1)])
def test_send_test_alert(
    root: str,
    settings: Settings,
    discord: respx.Route,
    tmp_path: Path,
    status: int,
    code: int,
) -> None:
    discord.mock(return_value=httpx.Response(status))

    result = runner.invoke(cli.app, ["ops", "send-test-alert"])

    assert result.exit_code == code
    (text,) = texts(discord)
    assert text.startswith("[gridcarbon] TEST | ")
    assert not (tmp_path / "lake").exists()
    assert_secret_free(result.stderr, result.stdout)
