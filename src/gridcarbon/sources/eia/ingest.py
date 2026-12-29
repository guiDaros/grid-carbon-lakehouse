"""Orchestration of one EIA ingestion run: plan, chunks, write order, counts (specs/002, T10a).

`D-n`, `FR-n`, `NFR-n` and `AC-n` refer to `specs/002-eia-ingestion/requirements.md` and, from
D-40, design.md.

For each stream, then each chunk, oldest first (design.md "Flow"):

1. fetch every page (throttle, retry, echo, envelope and `total` checks, D-31);
2. append the pages to bronze;
3. parse the page bytes (valid rows, quarantine records), after bronze, so that a parser
   failure leaves the raw pages;
4. `MERGE` the quarantine records (D-41);
5. check the quarantine share (D-51);
6. `MERGE` silver;
7. advance the coverage watermarks (D-38; nothing for the `DF` stream).

The run around the chunks (`pipeline_runs`, run context, failure record) is `gridcarbon.run`.

The first failure stops the run: no later step of that chunk and no later chunk runs, and what
earlier chunks committed stays. So a watermark can never move past a failed chunk. Tables are
opened only when a step has something to write to them.

`ops.pipeline_runs` gets `running` after planning and `succeeded` or `failed` at the end; a run
whose planning failed writes `failed` once. The row never holds an exception message. Any
`BaseException` but `SystemExit` marks the run `failed`, so Ctrl+C and a Rust panic do too.
"""

import time
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Final

import httpx
import structlog
from pydantic import SecretStr

from gridcarbon.config import ConfigError, Settings
from gridcarbon.coverage import PlanError, Stream
from gridcarbon.ops import (
    PipelineRun,
    StreamCounts,
    advance_watermarks,
    read_coverage,
    record_run,
)
from gridcarbon.quarantine import QuarantineShareError, check_quarantine_share, merge_quarantine
from gridcarbon.run import RunState, run_pipeline, utc_now
from gridcarbon.run import error_fields as _error_fields
from gridcarbon.sources.eia.client import EiaClient, EiaError
from gridcarbon.sources.eia.config import PAGE_LENGTH, RESPONDENTS
from gridcarbon.sources.eia.parser import parse_chunk
from gridcarbon.sources.eia.planner import Plan, plan
from gridcarbon.sources.eia.writers import (
    SOURCE_NAME,
    RunWindows,
    append_bronze,
    merge_silver,
    open_bronze,
    open_quarantine,
    open_silver,
)
from gridcarbon.windows import TimeWindow, WindowError

COMMAND: Final = "ingest eia"

# Errors whose message is built by our code from fixed text, route names, counts, dates and
# variable names only: never a URL, a response body or a secret. Every other error is
# reported by its class name alone (NFR-3, NFR-4).
_SAFE_MESSAGE_ERRORS: Final = (
    ConfigError,
    EiaError,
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
    """Where a run is, for the failure record and the log: a stream and one of its chunks."""

    stream: Stream
    chunk: TimeWindow

    def fields(self) -> dict[str, object]:
        return _position_fields((self.stream, self.chunk))


def run_ingest(
    root: str,
    settings: Settings,
    key: SecretStr,
    *,
    run_id: str,
    requested: TimeWindow | None,
    parent_run_id: str | None = None,
    page_length: int = PAGE_LENGTH,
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
    append (`ingested_at`).
    """

    def execute(run: PipelineRun, planned: Plan, state: RunState[_Position]) -> None:
        _run_chunks(
            root,
            settings,
            key,
            run,
            planned,
            state,
            page_length=page_length,
            now=now,
            clock=clock,
            sleep=sleep,
        )

    run_pipeline(
        root,
        settings,
        source=SOURCE_NAME,
        command=COMMAND,
        run_id=run_id,
        requested=requested,
        parent_run_id=parent_run_id,
        now=now,
        log=_log,
        read_coverage=read_coverage,
        record_run=record_run,
        plan=plan,
        streams=lambda planned: [item.stream for item in planned.streams],
        execute=execute,
        error_fields=error_fields,
    )


def _run_chunks(
    root: str,
    settings: Settings,
    key: SecretStr,
    run: PipelineRun,
    planned: Plan,
    state: RunState[_Position],
    *,
    page_length: int,
    now: Callable[[], datetime],
    clock: Callable[[], float],
    sleep: Callable[[float], None],
) -> None:
    """Every chunk of the plan, oldest first within each stream."""
    windows = RunWindows(requested=planned.requested, effective=planned.effective)
    with httpx.Client() as http:
        # One client for the whole run, so the throttle holds per process (D-25).
        client = EiaClient(http, key, clock=clock, sleep=sleep)
        for item in planned.streams:
            for chunk in item.chunks:
                state.position = _Position(item.stream, chunk)
                _ingest_chunk(
                    root,
                    settings,
                    client,
                    run,
                    windows,
                    item.stream,
                    chunk,
                    state.counts,
                    page_length=page_length,
                    now=now,
                )
                state.position = None


def _ingest_chunk(
    root: str,
    settings: Settings,
    client: EiaClient,
    run: PipelineRun,
    windows: RunWindows,
    stream: Stream,
    chunk: TimeWindow,
    counts: dict[Stream, StreamCounts],
    *,
    page_length: int,
    now: Callable[[], datetime],
) -> None:
    """One (stream, chunk), in the write order of the module docstring.

    `counts` is updated after each step, so that a failed run records what was written.
    """
    route = stream.route
    run_at = run.started_at

    fetched = client.fetch_chunk(stream, chunk, length=page_length)

    pages = append_bronze(
        open_bronze(root, route, settings),
        run.run_id,
        stream,
        chunk,
        fetched.pages,
        windows,
        now(),
        length=page_length,
    )
    total = counts[stream]
    counts[stream] = total = replace(total, pages=total.pages + pages)

    parsed = parse_chunk(route, fetched.pages)
    counts[stream] = total = replace(total, rows_fetched=total.rows_fetched + parsed.rows_read)

    if parsed.quarantine:
        merge_quarantine(
            open_quarantine(root, route, settings), parsed.quarantine, run.run_id, run_at
        )
        counts[stream] = total = replace(
            total, quarantined=total.quarantined + len(parsed.quarantine)
        )

    check_quarantine_share(route, parsed.rows_read, len(parsed.quarantine))

    inserted = updated = 0
    if parsed.silver:
        merged = merge_silver(
            open_silver(root, route, settings), route, parsed.silver, run.run_id, run_at
        )
        inserted, updated = merged.inserted, merged.updated
        counts[stream] = total = replace(
            total, inserted=total.inserted + inserted, updated=total.updated + updated
        )

    # After silver, or after skipping it for lack of rows: coverage, not values (D-38).
    advance_watermarks(
        root,
        settings,
        source=SOURCE_NAME,
        stream=stream,
        respondents=RESPONDENTS,
        chunk=chunk,
        run_id=run.run_id,
        updated_at=run_at,
    )
    counts[stream] = replace(total, chunks=total.chunks + 1)

    _log.info(
        "chunk ingested",
        **_position_fields((stream, chunk)),
        pages=pages,
        rows_fetched=parsed.rows_read,
        inserted=inserted,
        updated=updated,
        quarantined=len(parsed.quarantine),
    )


def _position_fields(position: tuple[Stream, TimeWindow] | None) -> dict[str, object]:
    if position is None:
        return {}
    stream, chunk = position
    return {
        "route": stream.route,
        "forecast": stream.forecast,
        "chunk_start": chunk.start.isoformat(),
        "chunk_end": chunk.end.isoformat(),
    }
