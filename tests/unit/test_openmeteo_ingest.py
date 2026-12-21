"""Open-Meteo runs through the CLI on local tables (specs/004, T7a, T7b).

HTTP is mocked from the recorded fixtures (`openmeteo_ingest_support`); the run time, the
throttle clock and the backoff sleep are injected.
"""

import json
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
import respx
from openmeteo_ingest_support import (
    BACKFILL,
    BACKFILL_AT,
    BACKFILL_WINDOW,
    END,
    HOUR,
    NAMES,
    REGULAR,
    RUN_AT,
    FakeOpenMeteo,
    Override,
    bronze,
    counts,
    coverage,
    editing,
    fixture_bytes,
    invoke,
    logged,
    requested_range,
    rows,
    runner,
    runs,
    set_up_lake,
    set_values,
    silver,
    versions,
)

from gridcarbon import cli
from gridcarbon.config import load_settings
from gridcarbon.coverage import Stream
from gridcarbon.ops import advance_watermarks, pipeline_runs_uri, watermarks_uri
from gridcarbon.sources.openmeteo.config import VARIABLE_NAMES, ZONES
from gridcarbon.sources.openmeteo.writers import quarantine_uri, silver_uri
from gridcarbon.windows import TimeWindow

# A row of the backfill window, and its source time in a response.
ROW = datetime(2026, 12, 19, 5, tzinfo=UTC)
ROW_TIME = "2026-12-19T05:00"
ROWS_PER_ZONE = (BACKFILL_WINDOW[1] - BACKFILL_WINDOW[0]) // HOUR


@pytest.fixture
def api() -> Iterator[FakeOpenMeteo]:
    with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        yield FakeOpenMeteo(router)


@pytest.fixture
def root(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> str:
    return set_up_lake(monkeypatch, str(tmp_path / "lake"))


def backfill(monkeypatch: pytest.MonkeyPatch) -> Any:  # noqa: ANN401  # typer's Result
    return invoke(monkeypatch, BACKFILL, at=BACKFILL_AT)


def regular(monkeypatch: pytest.MonkeyPatch, at: datetime = RUN_AT) -> Any:  # noqa: ANN401
    return invoke(monkeypatch, REGULAR, at=at)


def nulls(zone: str, *, before: datetime | None = None) -> Override:
    """Every value of `zone` is `null`, or only those of source times up to `before`."""

    def change(name: str, body: dict[str, Any]) -> None:
        if name != zone:
            return
        for time in body["hourly"]["time"]:
            if before is None or datetime.fromisoformat(time).replace(tzinfo=UTC) <= before:
                set_values(body, time, None)

    return editing(change)


# --- backfill ---------------------------------------------------------------------------


def test_a_backfill_requests_each_zone_and_stores_rows(
    monkeypatch: pytest.MonkeyPatch, root: str, api: FakeOpenMeteo
) -> None:
    result = backfill(monkeypatch)

    assert result.exit_code == 0, result.stderr
    assert api.zones() == NAMES
    for zone, (_, host, request) in zip(ZONES, api.requests, strict=True):
        params = request.url.params
        assert host == "historical-forecast-api.open-meteo.com"
        assert (params["latitude"], params["longitude"]) == (zone.latitude, zone.longitude)
        assert params["hourly"] == ",".join(VARIABLE_NAMES)
        assert (params["wind_speed_unit"], params["timezone"]) == ("ms", "GMT")
        assert requested_range(request) == BACKFILL_WINDOW
    assert len(silver(root)) == 5 * ROWS_PER_ZONE
    assert coverage(root) == {name: END - HOUR for name in NAMES}
    # AC-3: both windows are logged.
    for line in logged(result):
        assert line["window_start"] == BACKFILL_WINDOW[0].isoformat()
        assert line["requested_start"] == "2026-12-21T00:00:00+00:00"
        assert (line["source"], line["window_end"]) == ("openmeteo", END.isoformat())
    (run,) = runs(root)
    assert (run["status"], run["command"], run["mode"]) == (
        "succeeded",
        "ingest openmeteo",
        "backfill",
    )
    assert counts(run) == {
        "chunks": 5,
        "pages": 5,
        "rows_fetched": 5 * ROWS_PER_ZONE,
        "inserted": 5 * ROWS_PER_ZONE,
        "updated": 0,
        "quarantined": 0,
    }


@pytest.mark.parametrize(
    "arguments",
    [
        ["--start", "2026-12-20T00:00Z"],
        ["--end", "2026-12-20T00:00Z"],
        ["--start", "2026-12-20T00:30Z", "--end", "2026-12-21T00:00Z"],
        ["--start", "2026-12-20T00:00Z", "--end", "2026-12-21T13:00Z"],
        ["--start", "2021-12-31T23:00Z", "--end", "2022-01-02T00:00Z"],
    ],
    ids=["only start", "only end", "unaligned", "future end", "before 2022"],
)
def test_a_bad_window_fails_before_any_request(
    monkeypatch: pytest.MonkeyPatch, root: str, api: FakeOpenMeteo, arguments: list[str]
) -> None:
    result = invoke(monkeypatch, [*REGULAR, *arguments], at=BACKFILL_AT)

    assert result.exit_code == 1
    assert api.requests == []
    assert bronze(root) == []
    assert logged(result)[-1]["event"] == "ingest openmeteo failed"


def test_a_start_at_the_earliest_date_is_accepted(
    monkeypatch: pytest.MonkeyPatch, root: str, api: FakeOpenMeteo
) -> None:
    result = invoke(
        monkeypatch,
        [*REGULAR, "--start", "2022-01-01T00:00Z", "--end", "2022-01-01T01:00Z"],
        at=BACKFILL_AT,
    )

    assert result.exit_code == 0, result.stderr  # nothing recorded for 2022: all skipped
    assert len(api.requests) == 5


def test_an_end_at_the_current_hour_is_accepted_and_a_long_window_is_split(
    monkeypatch: pytest.MonkeyPatch, root: str, api: FakeOpenMeteo
) -> None:
    result = invoke(
        monkeypatch,
        [*REGULAR, "--start", "2026-12-14T12:00Z", "--end", "2026-12-21T12:00Z"],
        at=BACKFILL_AT,
    )

    assert result.exit_code == 0, result.stderr
    assert len(api.requests) == 10  # 10 days padded: two chunks of at most 7 per zone
    skipped = counts(runs(root)[0])["skipped_hours"]
    # The first chunk starts before anything recorded: skipped hours are per (zone, chunk).
    assert set(skipped) == set(NAMES)
    assert skipped["FR"]["2026-12-11T12:00:00+00:00"] == 156  # hours before 12-18T00:00
    assert coverage(root) == {name: END - HOUR for name in NAMES}


def test_the_failure_of_the_second_zone_keeps_the_first_and_stops(
    monkeypatch: pytest.MonkeyPatch, root: str, api: FakeOpenMeteo
) -> None:
    api.override = lambda zone, *_: httpx.Response(400) if zone == "ERCO" else None

    result = backfill(monkeypatch)

    assert result.exit_code == 1
    assert api.zones() == ["CISO", "ERCO"]
    assert {zone for zone, _ in silver(root)} == {"CISO"}
    assert len(bronze(root)) == 1
    assert list(coverage(root)) == ["CISO"]
    (run,) = runs(root)
    assert run["status"] == "failed"
    assert run["error_summary"].startswith(
        "run failed: OpenMeteoError; stream weather_hourly; zone ERCO; chunk ["
    )
    assert run["error_summary"].endswith("status 400")


def test_a_body_that_is_not_utf8_writes_nothing(
    monkeypatch: pytest.MonkeyPatch, root: str, api: FakeOpenMeteo
) -> None:
    api.override = lambda *_: httpx.Response(200, content=b"\xff\xfe")

    result = backfill(monkeypatch)

    assert result.exit_code == 1
    assert bronze(root) == []
    assert logged(result)[-1]["error_type"] == "ParseError"


def _edit(change: Any) -> bytes:  # noqa: ANN401  # a function of the decoded body
    body = json.loads(fixture_bytes("forecast", "CISO"))
    change(body)
    return json.dumps(body).encode()


VIOLATIONS = {
    "not JSON": b"<html></html>",
    "not an object": b"[]",
    "error": _edit(lambda b: b.update(error=True, reason="x")),
    "offset": _edit(lambda b: b.update(utc_offset_seconds=3600)),
    "variable missing": _edit(lambda b: b["hourly"].pop("cloud_cover")),
    "unit missing": _edit(lambda b: b["hourly_units"].pop("cloud_cover")),
    "other unit": _edit(lambda b: b["hourly_units"].update(wind_speed_10m="km/h")),
    "lengths": _edit(lambda b: b["hourly"]["cloud_cover"].pop()),
    "not consecutive": _edit(lambda b: b["hourly"]["time"].__setitem__(3, "2027-01-01T00:00")),
    "not spanning": _edit(lambda b: None),  # the forecast window does not cover a backfill
}


@pytest.mark.parametrize("case", VIOLATIONS)
def test_a_broken_response_keeps_bronze_only(
    monkeypatch: pytest.MonkeyPatch, root: str, api: FakeOpenMeteo, case: str
) -> None:
    api.override = lambda *_: httpx.Response(200, content=VIOLATIONS[case])

    result = backfill(monkeypatch)

    assert result.exit_code == 1
    (page,) = bronze(root)
    assert page["payload"].encode() == VIOLATIONS[case]
    assert versions(root) == [None, None, None]
    assert logged(result)[-1]["error_type"] == "ParseError"


def test_values_reach_silver_with_radiation_of_the_next_hour(
    monkeypatch: pytest.MonkeyPatch, root: str, api: FakeOpenMeteo
) -> None:
    def change(zone: str, body: dict[str, Any]) -> None:
        set_values(body, ROW_TIME, 11.0, "temperature_2m", "shortwave_radiation")
        set_values(body, "2026-12-19T06:00", 22.0, "temperature_2m", "shortwave_radiation")

    api.override = editing(change)

    assert backfill(monkeypatch).exit_code == 0
    row = silver(root)["FR", ROW]
    assert (row["temperature_2m"], row["shortwave_radiation"]) == (11.0, 22.0)
    assert ("FR", END) not in silver(root)  # the last source time gives no row


def test_a_null_hour_is_skipped_counted_and_keeps_the_stored_row(
    monkeypatch: pytest.MonkeyPatch, root: str, api: FakeOpenMeteo
) -> None:
    assert backfill(monkeypatch).exit_code == 0
    stored = silver(root)["FR", ROW]
    api.override = editing(
        lambda zone, body: set_values(body, ROW_TIME, None, "cloud_cover") if zone == "FR" else None
    )

    later = BACKFILL_AT + timedelta(minutes=1)
    assert invoke(monkeypatch, BACKFILL, at=later).exit_code == 0
    assert silver(root)["FR", ROW] == stored
    assert rows(quarantine_uri(root)) == []
    assert counts(runs(root)[-1])["skipped_hours"] == {"FR": {BACKFILL_WINDOW[0].isoformat(): 1}}


@pytest.mark.parametrize("value", [1000.0, "3", True], ids=["range", "text", "boolean"])
def test_an_invalid_value_is_quarantined_and_the_rest_reach_silver(
    monkeypatch: pytest.MonkeyPatch, root: str, api: FakeOpenMeteo, value: object
) -> None:
    api.override = editing(
        lambda zone, body: (
            set_values(body, ROW_TIME, value, "temperature_2m") if zone == "FR" else None
        )
    )

    result = backfill(monkeypatch)

    assert result.exit_code == 0, result.stderr
    (record,) = rows(quarantine_uri(root))
    assert (record["route"], record["reason"]) == ("weather_hourly", "invalid_record")
    assert ("FR", ROW) not in silver(root)
    assert len(silver(root)) == 5 * ROWS_PER_ZONE - 1
    assert counts(runs(root)[0])["quarantined"] == 1


@pytest.mark.parametrize(("bad", "exit_code"), [(4, 0), (5, 1)], ids=["5 percent", "over"])
def test_the_quarantine_share_limit(
    monkeypatch: pytest.MonkeyPatch, root: str, api: FakeOpenMeteo, bad: int, exit_code: int
) -> None:
    # 8 requested hours + 72 = 80 rows: 4 are exactly 5%.
    def change(zone: str, body: dict[str, Any]) -> None:
        for time in body["hourly"]["time"][:bad]:
            set_values(body, time, 1000.0, "temperature_2m")

    api.override = editing(change)

    result = invoke(
        monkeypatch,
        [*REGULAR, "--start", "2026-12-21T00:00Z", "--end", "2026-12-21T08:00Z"],
        at=BACKFILL_AT,
    )

    assert result.exit_code == exit_code, result.stderr
    zones_run = 5 if exit_code == 0 else 1  # over the limit, the first zone stops the run
    assert len(rows(quarantine_uri(root))) == bad * zones_run
    assert bool(silver(root)) == (exit_code == 0)
    assert bool(coverage(root)) == (exit_code == 0)
    if exit_code:
        assert len(bronze(root)) == 1
        summary = runs(root)[0]["error_summary"]
        assert "weather_hourly/CISO: 5 of 80 records read were quarantined (6.2%)" in summary


def test_a_zone_without_data_in_a_backfill_warns_and_is_recorded(
    monkeypatch: pytest.MonkeyPatch, root: str, api: FakeOpenMeteo
) -> None:
    api.override = nulls("ES")

    result = backfill(monkeypatch)

    assert result.exit_code == 0, result.stderr
    (warning,) = [line for line in logged(result) if line["level"] == "warning"]
    assert (warning["dataset"], warning["zone"]) == ("weather_hourly", "ES")
    (run,) = runs(root)
    assert run["status"] == "succeeded"
    assert counts(run)["empty_zones"] == ["ES"]
    assert counts(run)["skipped_hours"] == {"ES": {BACKFILL_WINDOW[0].isoformat(): ROWS_PER_ZONE}}
    assert "ES" not in coverage(root)


# --- regular runs and watermarks ----------------------------------------------------------


def test_a_regular_run_stores_future_hours_and_covers_up_to_end(
    monkeypatch: pytest.MonkeyPatch, root: str, api: FakeOpenMeteo
) -> None:
    assert backfill(monkeypatch).exit_code == 0
    for source in ("eia", "entsoe"):
        advance_watermarks(
            root,
            load_settings(),
            source=source,
            stream=Stream("weather_hourly", forecast=False),
            respondents=("FR",),
            chunk=TimeWindow(END - 30 * HOUR, END - 20 * HOUR),
            run_id="other",
            updated_at=BACKFILL_AT,
        )
    api.requests.clear()

    result = regular(monkeypatch)

    assert result.exit_code == 0, result.stderr
    assert api.zones() == NAMES
    for _, host, request in api.requests:
        assert host == "api.open-meteo.com"
        assert requested_range(request) == (END - 72 * HOUR, END + 48 * HOUR)
        assert not {"past_days", "forecast_days"} & set(request.url.params)
    assert max(start for _, start in silver(root)) == END + 47 * HOUR
    assert coverage(root) == {name: END - HOUR for name in NAMES}
    for source in ("eia", "entsoe"):
        assert coverage(root, source) == {"FR": END - 21 * HOUR}
    # AC-8: the recorded response, byte for byte.
    assert fixture_bytes("forecast", "CISO") in {p["payload"].encode() for p in bronze(root)}


def test_a_regular_run_without_watermarks_asks_for_a_backfill(
    monkeypatch: pytest.MonkeyPatch, root: str, api: FakeOpenMeteo
) -> None:
    result = regular(monkeypatch)

    assert result.exit_code == 1
    assert api.requests == []
    assert logged(result)[-1]["error_type"] == "MissingCoverageError"
    assert runs(root)[0]["status"] == "failed"


@pytest.mark.parametrize(("extra", "exit_code"), [(0, 0), (1, 1)], ids=["7 days", "over"])
def test_the_gap_limit_of_a_regular_run(
    monkeypatch: pytest.MonkeyPatch, root: str, api: FakeOpenMeteo, extra: int, exit_code: int
) -> None:
    covered_through = END - timedelta(days=7) - (1 + extra) * HOUR
    advance_watermarks(
        root,
        load_settings(),
        source="openmeteo",
        stream=Stream("weather_hourly", forecast=False),
        respondents=tuple(NAMES),
        chunk=TimeWindow(covered_through, covered_through + HOUR),
        run_id="old",
        updated_at=BACKFILL_AT,
    )

    result = regular(monkeypatch)

    assert result.exit_code == exit_code, result.stderr
    assert bool(api.requests) == (exit_code == 0)
    if exit_code:
        assert logged(result)[-1]["error_type"] == "GapTooLargeError"


def test_older_and_disjoint_backfills_never_move_the_watermark_back(
    monkeypatch: pytest.MonkeyPatch, root: str, api: FakeOpenMeteo
) -> None:
    def window(start: str, end: str) -> Any:  # noqa: ANN401
        return invoke(monkeypatch, [*REGULAR, "--start", start, "--end", end], at=BACKFILL_AT)

    assert window("2026-12-21T00:00Z", "2026-12-21T02:00Z").exit_code == 0
    covered = coverage(root)

    assert window("2026-12-21T00:00Z", "2026-12-21T01:00Z").exit_code == 0
    assert coverage(root) == covered

    assert window("2026-12-21T11:00Z", "2026-12-21T12:00Z").exit_code == 0
    assert coverage(root) == {name: END - HOUR for name in NAMES}  # padded: contiguous


def test_a_disjoint_chunk_writes_data_and_logs_both_values(
    monkeypatch: pytest.MonkeyPatch, root: str, api: FakeOpenMeteo
) -> None:
    advance_watermarks(
        root,
        load_settings(),
        source="openmeteo",
        stream=Stream("weather_hourly", forecast=False),
        respondents=tuple(NAMES),
        chunk=TimeWindow(END - 200 * HOUR, END - 190 * HOUR),
        run_id="old",
        updated_at=BACKFILL_AT,
    )

    result = backfill(monkeypatch)

    assert result.exit_code == 0, result.stderr
    assert coverage(root) == {name: END - 191 * HOUR for name in NAMES}
    warning = next(line for line in logged(result) if line["level"] == "warning")
    assert warning["covered_through"] == (END - 191 * HOUR).isoformat()
    assert warning["chunk_start"] == BACKFILL_WINDOW[0].isoformat()
    assert len(silver(root)) == 5 * ROWS_PER_ZONE


def test_zones_with_only_future_data_fail_the_run_after_the_others_commit(
    monkeypatch: pytest.MonkeyPatch, root: str, api: FakeOpenMeteo
) -> None:
    empty = ["CISO", "FR"]
    assert backfill(monkeypatch).exit_code == 0
    before = coverage(root)
    first, second = (nulls(zone, before=END) for zone in empty)

    def override(zone: str, *rest: Any) -> httpx.Response | None:  # noqa: ANN401
        chosen = {empty[0]: first, empty[1]: second}.get(zone)
        return None if chosen is None else chosen(zone, *rest)

    api.override = override

    result = regular(monkeypatch, at=RUN_AT + HOUR)

    assert result.exit_code == 1
    last = logged(result)[-1]
    assert last["error_type"] == "NoDataError"
    assert last["error"].endswith("weather_hourly/CISO, weather_hourly/FR")
    now_covered = coverage(root)
    assert {z: now_covered[z] for z in empty} == {z: before[z] for z in empty}
    assert {z: c for z, c in now_covered.items() if z not in empty} == {
        z: END for z in NAMES if z not in empty
    }
    assert ("FR", END + 2 * HOUR) in silver(root)  # future hours are stored all the same
    failed = runs(root)[-1]
    assert failed["status"] == "failed"
    assert "weather_hourly/CISO, weather_hourly/FR" in failed["error_summary"]
    assert counts(failed)["chunks"] == 5


def test_a_zone_with_only_nulls_is_named_by_a_regular_run(
    monkeypatch: pytest.MonkeyPatch, root: str, api: FakeOpenMeteo
) -> None:
    assert backfill(monkeypatch).exit_code == 0
    before = coverage(root)["DE-LU"]
    api.override = nulls("DE-LU")

    result = regular(monkeypatch, at=RUN_AT + HOUR)

    assert result.exit_code == 1
    assert logged(result)[-1]["error"].endswith("weather_hourly/DE-LU")
    assert coverage(root)["DE-LU"] == before


# --- errors and logs ------------------------------------------------------------------------

QUOTED_TEXT = "https://api.open-meteo.com/v1/forecast?latitude=35.37 REASON-TEXT"


@pytest.mark.parametrize("kind", ["status 400", "status 500", "transport error"])
def test_no_url_or_reason_reaches_logs_or_the_run_table(
    monkeypatch: pytest.MonkeyPatch, root: str, api: FakeOpenMeteo, kind: str
) -> None:
    def override(*_: Any) -> httpx.Response:  # noqa: ANN401
        if kind == "transport error":
            raise httpx.ConnectError(QUOTED_TEXT)
        return httpx.Response(int(kind.split()[1]), json={"error": True, "reason": QUOTED_TEXT})

    api.override = override

    result = backfill(monkeypatch)

    assert result.exit_code == 1
    stored = str(rows(pipeline_runs_uri(root)))
    for text in (result.output, result.stderr, stored):
        assert "REASON-TEXT" not in text
        assert "open-meteo.com" not in text
    assert rows(silver_uri(root)) == [] and rows(watermarks_uri(root)) == []


def test_an_interrupt_exits_130(monkeypatch: pytest.MonkeyPatch, root: str) -> None:
    def interrupted(*_: object, **__: object) -> None:
        raise KeyboardInterrupt

    monkeypatch.setattr(cli, "run_openmeteo_ingest", interrupted)

    assert invoke_raw(REGULAR) == 130


def invoke_raw(arguments: list[str]) -> int:
    return runner.invoke(cli.app, arguments).exit_code


def test_a_missing_storage_uri_fails_without_a_request(api: FakeOpenMeteo) -> None:
    assert invoke_raw(REGULAR) == 1
    assert api.requests == []
