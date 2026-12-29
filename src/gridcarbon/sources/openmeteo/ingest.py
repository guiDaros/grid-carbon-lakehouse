"""Orchestration of one Open-Meteo run: plan, chunks, write order, counts (specs/004, T7a).

`D-n`, `FR-n`, `NFR-n` and `AC-n` refer to `specs/004-openmeteo-ingestion/requirements.md`; the
flow is in design.md "Flow". For each zone, then each chunk, oldest first:

1. fetch the response (throttle, retry, status);
2. check that the body is strict UTF-8; if not, nothing is written (FR-6);
3. append the body to bronze, before anything parses it;
4. parse it (envelope and time checks fail the chunk; hours, skipped hours, quarantine);
5. `MERGE` the quarantine records;
6. check the quarantine share (D-5, FR-11);
7. `MERGE` silver;
8. advance the zone's watermark, only if the chunk has data, and with the chunk clipped to the
   run's `end` (D-7, FR-13): future hours are stored and never count as coverage.

The first technical failure stops the run: no later step of that chunk and no later chunk runs, and
what earlier chunks committed stays. Tables are opened only when a step has something to write.

A chunk "has data" when at least one silver row starts in `[chunk.start, min(chunk.end, end))`
(FR-14); a chunk in which every hour was skipped or quarantined has none.

The run around the chunks (`pipeline_runs`, run context, failure record) and the empty-zone rules
are `gridcarbon.run`: a regular run in which a zone had no data over its whole window fails after
every chunk ran (D-8); a backfill warns and records the zone under `empty_zones`.
"""

import time
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Final

import httpx
import structlog

from gridcarbon.config import ConfigError, Settings
from gridcarbon.coverage import Mode, PlanError, Stream, coverage_chunk
from gridcarbon.ops import (
    PipelineRun,
    StreamCounts,
    advance_watermarks,
    read_coverage,
    record_run,
)
from gridcarbon.quarantine import QuarantineShareError, check_quarantine_share, merge_quarantine
from gridcarbon.run import (
    NoDataError,
    RunState,
    note_empty_pairs,
    require_data,
    run_pipeline,
    utc_now,
)
from gridcarbon.run import error_fields as _error_fields
from gridcarbon.sources.openmeteo.client import OpenMeteoClient, OpenMeteoError, route_label
from gridcarbon.sources.openmeteo.config import WEATHER_HOURLY, Zone
from gridcarbon.sources.openmeteo.parser import ParseError, parse_chunk
from gridcarbon.sources.openmeteo.planner import Plan, plan
from gridcarbon.sources.openmeteo.writers import (
    append_bronze,
    merge_silver,
    open_bronze,
    open_quarantine,
    open_silver,
)
from gridcarbon.storage import Source
from gridcarbon.windows import TimeWindow, WindowError

COMMAND: Final = "ingest openmeteo"
SOURCE: Final = Source.OPENMETEO.value
STREAM: Final = Stream(WEATHER_HOURLY, forecast=False)


# Errors whose message is built by our code from fixed text, route names, counts and dates only:
# never a URL or a response body. Every other error is reported by its class name alone (NFR-3).
_SAFE_MESSAGE_ERRORS: Final = (
    ConfigError,
    NoDataError,
    OpenMeteoError,
    ParseError,
    PlanError,
    QuarantineShareError,
    WindowError,
)

_log = structlog.get_logger(__name__)


def error_fields(error: BaseException) -> dict[str, object]:
    """The only fields of an error that may be logged: its class and, if safe, its message."""
    return _error_fields(error, _SAFE_MESSAGE_ERRORS)


@dataclass(frozen=True)
class _Position:
    """Where a run is, for the failure record and the log: a zone and one of its chunks."""

    zone: Zone
    chunk: TimeWindow

    @property
    def stream(self) -> Stream:
        return STREAM

    def detail(self) -> str:
        return f"zone {self.zone.name}"

    def fields(self) -> dict[str, object]:
        return {
            "dataset": WEATHER_HOURLY,
            "zone": self.zone.name,
            "chunk_start": self.chunk.start.isoformat(),
            "chunk_end": self.chunk.end.isoformat(),
        }


def run_ingest(
    root: str,
    settings: Settings,
    *,
    run_id: str,
    requested: TimeWindow | None,
    parent_run_id: str | None = None,
    now: Callable[[], datetime] = utc_now,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> None:
    """Run one ingestion: a backfill of `requested`, or a regular run if it is `None`.

    Returns when every chunk is committed and the run is recorded as `succeeded`. Otherwise it
    records the run as `failed` (best effort), logs it and re-raises the error: `PlanError`
    before any request, or whatever stopped a chunk, `KeyboardInterrupt` and other
    `BaseException`s included. Callers must report it with `error_fields` only.

    `now` is read once for the run time, which plans the window and stamps silver, quarantine,
    watermarks and `started_at`; it is read again only for `finished_at` and for each bronze
    append (`ingested_at`, which also sets the partition).
    """

    def execute(run: PipelineRun, planned: Plan, state: RunState[_Position]) -> None:
        _run_chunks(root, settings, run, planned, state, now=now, clock=clock, sleep=sleep)

    run_pipeline(
        root,
        settings,
        source=SOURCE,
        command=COMMAND,
        run_id=run_id,
        requested=requested,
        parent_run_id=parent_run_id,
        now=now,
        log=_log,
        read_coverage=read_coverage,
        record_run=record_run,
        plan=plan,
        streams=lambda planned: [STREAM],
        execute=execute,
        error_fields=error_fields,
        failure_detail=_failure_detail,
    )


def _run_chunks(
    root: str,
    settings: Settings,
    run: PipelineRun,
    planned: Plan,
    state: RunState[_Position],
    *,
    now: Callable[[], datetime],
    clock: Callable[[], float],
    sleep: Callable[[float], None],
) -> None:
    """Every chunk of the plan, then the end-of-run step over the zones."""
    # (dataset, zone) pairs for which some chunk had data.
    with_data: set[tuple[str, str]] = set()
    with httpx.Client() as http:
        # One client for the whole run, so the throttle holds per process (D-16, NFR-1).
        client = OpenMeteoClient(http, clock=clock, sleep=sleep)
        for zone_plan in planned.zones:
            for chunk in zone_plan.chunks:
                state.position = _Position(zone_plan.zone, chunk)
                _ingest_chunk(
                    root,
                    settings,
                    client,
                    run,
                    planned,
                    zone_plan.zone,
                    chunk,
                    state.counts,
                    with_data,
                    now,
                )
                state.position = None
    # After every chunk ran, so that the other zones' data and watermarks are committed (D-8).
    pairs = [(STREAM, zone_plan.zone.name) for zone_plan in planned.zones]
    if run.mode is Mode.BACKFILL:
        note_empty_pairs(
            pairs,
            with_data,
            state.counts,
            log=_log,
            message="no data over the whole window of a backfill",
        )
    else:
        require_data(pairs, with_data)


def _require_utf8(body: bytes) -> None:
    """FR-6: fail before bronze, with fixed text and nothing quoting the body chained to it."""
    try:
        body.decode("utf-8")
    except UnicodeDecodeError:
        pass
    else:
        return
    raise ParseError("response body is not valid UTF-8")


def _ingest_chunk(
    root: str,
    settings: Settings,
    client: OpenMeteoClient,
    run: PipelineRun,
    planned: Plan,
    zone: Zone,
    chunk: TimeWindow,
    counts: dict[Stream, StreamCounts],
    with_data: set[tuple[str, str]],
    now: Callable[[], datetime],
) -> None:
    """One (zone, chunk), in the write order of the module docstring.

    `counts` is updated after each step, so that a failed run records what was written.
    """
    run_at = run.started_at

    body = client.fetch_chunk(planned.mode, zone, chunk)
    _require_utf8(body)

    pages = append_bronze(
        open_bronze(root, settings),
        run.run_id,
        zone,
        chunk,
        body,
        planned.requested,
        planned.effective,
        now(),
    )
    _bump(counts, pages=pages)

    parsed = parse_chunk(zone, chunk, body)
    _bump(counts, rows_fetched=parsed.rows_read)
    if parsed.rows_skipped:
        _add_skipped(counts, zone, chunk, parsed.rows_skipped)

    if parsed.quarantine:
        merge_quarantine(open_quarantine(root, settings), parsed.quarantine, run.run_id, run_at)
        _bump(counts, quarantined=len(parsed.quarantine))

    check_quarantine_share(route_label(zone), parsed.rows_read, len(parsed.quarantine))

    inserted = updated = 0
    if parsed.silver:
        merged = merge_silver(open_silver(root, settings), parsed.silver, run.run_id, run_at)
        inserted, updated = merged.inserted, merged.updated
        _bump(counts, inserted=inserted, updated=updated)

    # After silver: coverage, not values (FR-13). Only the part of the chunk before `end` counts.
    covered = coverage_chunk(chunk, planned.effective.end)
    has_data = covered is not None and any(
        covered.start <= row.period_start_utc < covered.end for row in parsed.silver
    )
    if covered is not None and has_data:
        advance_watermarks(
            root,
            settings,
            source=SOURCE,
            stream=STREAM,
            respondents=(zone.name,),
            chunk=covered,
            run_id=run.run_id,
            updated_at=run_at,
        )
        with_data.add((WEATHER_HOURLY, zone.name))
    _bump(counts, chunks=1)

    _log.info(
        "chunk ingested",
        **_Position(zone, chunk).fields(),
        pages=pages,
        rows_fetched=parsed.rows_read,
        skipped_hours=parsed.rows_skipped,
        inserted=inserted,
        updated=updated,
        quarantined=len(parsed.quarantine),
        has_data=has_data,
    )


def _bump(
    counts: dict[Stream, StreamCounts],
    *,
    chunks: int = 0,
    pages: int = 0,
    rows_fetched: int = 0,
    inserted: int = 0,
    updated: int = 0,
    quarantined: int = 0,
) -> None:
    current = counts[STREAM]
    counts[STREAM] = replace(
        current,
        chunks=current.chunks + chunks,
        pages=current.pages + pages,
        rows_fetched=current.rows_fetched + rows_fetched,
        inserted=current.inserted + inserted,
        updated=current.updated + updated,
        quarantined=current.quarantined + quarantined,
    )


def _add_skipped(
    counts: dict[Stream, StreamCounts], zone: Zone, chunk: TimeWindow, skipped: int
) -> None:
    """D-10: skipped hours per (zone, chunk start)."""
    current = counts[STREAM]
    by_chunk = {**current.skipped_hours.get(zone.name, {}), chunk.start.isoformat(): skipped}
    counts[STREAM] = replace(current, skipped_hours={**current.skipped_hours, zone.name: by_chunk})


def _failure_detail(position: _Position | None, error: BaseException) -> str | None:
    """Config-only text for `RunError.detail`: the zone of a failed chunk, or the empty zones.

    For a quarantine share over the limit it adds the share (route name and counts only, AC-13).
    """
    if position is not None:
        if isinstance(error, QuarantineShareError):
            return f"{position.detail()}; {error}"
        return position.detail()
    return error.detail if isinstance(error, NoDataError) else None
