"""Orchestration of one ENTSO-E ingestion run: plan, chunks, write order, counts (specs/003, T7a).

`D-n`, `FR-n`, `NFR-n` and `AC-n` refer to `specs/003-entsoe-ingestion/requirements.md`; the flow is
in design.md "Flow". For each dataset, then each zone, then each chunk, oldest first:

1. fetch the response (throttle, retry, status and token-echo checks);
2. check that the body is strict UTF-8; if not, nothing is written (D-22);
3. append the body to bronze, before anything reads it;
4. classify it: a no-data acknowledgement ends the chunk here (no rows, no watermark; D-17, FR-18),
   any other acknowledgement, a `DOCTYPE`, malformed XML or an unexpected root fails the chunk;
5. parse it (`Period` and curve checks fail the chunk; records, quarantine);
6. `MERGE` the quarantine records;
7. check the quarantine share (D-51; D-5, FR-12);
8. `MERGE` silver;
9. advance the watermark of the (dataset, zone), only if the chunk has data, and with the chunk
   clipped to the run's `end` (D-16, FR-14).

The first technical failure stops the run: no later step of that chunk and no later chunk runs, and
what earlier chunks committed stays. So a watermark can never move past a failed chunk. Tables are
opened only when a step has something to write to them.

A chunk "has data" when at least one silver row starts in `[chunk.start, min(chunk.end, end))`:
what lies before the chunk or at or after `end` (`A44` returns whole local days, D-32) is stored
but does not count (D-17).

`ops.pipeline_runs` gets `running` after planning and `succeeded` or `failed` at the end; a run
whose planning failed writes `failed` once. The row never holds an exception message; a failed
chunk adds the zone name, which comes from configuration. Any `BaseException` but `SystemExit`
marks the run `failed`, so Ctrl+C and a Rust panic do too.

A backfill in which a (dataset, zone) has no data over its whole window succeeds, logs a warning
and records the zone in `route_counts` (D-35): a wrong EIC code answers exactly like a gap (D-30).
A *regular* run fails instead (D-17, D-23): after every chunk ran, one `NoDataError` names each
(dataset, zone) with no data over its whole window. It goes through the same failure record as any
other error, with the counts of what was committed. A technical failure stops the loop before the
check, so the check never replaces its error (AC-37).
"""

import time
from collections.abc import Callable, Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Final

import httpx
import structlog
from pydantic import SecretStr

from gridcarbon.config import ConfigError, Settings
from gridcarbon.coverage import Mode, PlanError, Stream
from gridcarbon.logging import run_context
from gridcarbon.ops import (
    PipelineRun,
    RunError,
    RunStatus,
    StreamCounts,
    advance_watermarks,
    read_coverage,
    record_run,
)
from gridcarbon.quarantine import QuarantineShareError, check_quarantine_share, merge_quarantine
from gridcarbon.sources.entsoe.client import EntsoeClient, EntsoeError, route_label
from gridcarbon.sources.entsoe.config import SOURCE
from gridcarbon.sources.entsoe.documents import DocumentError, Kind, classify, require_utf8
from gridcarbon.sources.entsoe.parser import parse_chunk
from gridcarbon.sources.entsoe.planner import PairPlan, Plan, coverage_chunk, plan
from gridcarbon.sources.entsoe.writers import (
    append_bronze,
    merge_silver,
    open_bronze,
    open_quarantine,
    open_silver,
)
from gridcarbon.windows import TimeWindow, WindowError

COMMAND: Final = "ingest entsoe"


class NoDataError(Exception):
    """A regular run in which some (dataset, zone) pairs had no data over their whole window.

    `pairs` and the message come from configuration (dataset and zone names) only.
    """

    def __init__(self, pairs: Sequence[tuple[str, str]]) -> None:
        self.pairs = tuple(pairs)
        self.detail = "no data for " + ", ".join(f"{d}/{z}" for d, z in self.pairs)
        super().__init__(
            f"no data over the whole window: {', '.join(f'{d}/{z}' for d, z in pairs)}"
        )


# Errors whose message is built by our code from fixed text, route names, counts, dates and
# variable names only: never a URL, a response body or a secret. Every other error is reported by
# its class name alone (NFR-3, NFR-4). `DocumentError` and its `ParseError` use fixed text.
_SAFE_MESSAGE_ERRORS: Final = (
    ConfigError,
    DocumentError,
    EntsoeError,
    NoDataError,
    PlanError,
    QuarantineShareError,
    WindowError,
)

_log = structlog.get_logger(__name__)


def _utc_now() -> datetime:
    return datetime.now(UTC)


def error_fields(error: BaseException) -> dict[str, object]:
    """The only fields of an error that may be logged: its class and, if safe, its message."""
    fields: dict[str, object] = {"error_type": type(error).__name__}
    if isinstance(error, _SAFE_MESSAGE_ERRORS):
        fields["error"] = str(error)
    return fields


@dataclass(frozen=True)
class _Position:
    """Where a run is, for the failure record and the log: a pair and one of its chunks."""

    pair: PairPlan
    chunk: TimeWindow

    def detail(self) -> str:
        return f"zone {self.pair.zone.name}"

    def fields(self) -> dict[str, object]:
        return {
            "dataset": self.pair.dataset.name,
            "zone": self.pair.zone.name,
            "chunk_start": self.chunk.start.isoformat(),
            "chunk_end": self.chunk.end.isoformat(),
        }


def run_ingest(
    root: str,
    settings: Settings,
    token: SecretStr,
    *,
    run_id: str,
    requested: TimeWindow | None,
    now: Callable[[], datetime] = _utc_now,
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
    run_at = now()
    mode = Mode.REGULAR if requested is None else Mode.BACKFILL
    run = PipelineRun(
        run_id=run_id,
        source=SOURCE,
        command=COMMAND,
        mode=mode,
        status=RunStatus.RUNNING,
        started_at=run_at,
        requested=requested,
    )
    with run_context(run_id=run_id, source=SOURCE), _requested_context(requested):
        try:
            # A backfill does not read coverage (design.md "Planner").
            coverage = read_coverage(root, settings, SOURCE) if requested is None else {}
            planned = plan(requested, run_at, coverage)
        except SystemExit:
            raise
        except BaseException as error:
            _record_failure(root, settings, run, RunError.from_exception(error), now())
            _log.error("ingest run failed", mode=mode.value, **error_fields(error))
            raise

        with run_context(
            run_id=run_id,
            source=SOURCE,
            window_start=planned.effective.start,
            window_end=planned.effective.end,
        ):
            _run_planned(
                root,
                settings,
                token,
                replace(run, effective=planned.effective),
                planned,
                now=now,
                clock=clock,
                sleep=sleep,
            )


def _requested_context(requested: TimeWindow | None) -> AbstractContextManager[object]:
    """Binds `requested_start` and `requested_end` in a backfill, nothing in a regular run."""
    if requested is None:
        return structlog.contextvars.bound_contextvars()
    return structlog.contextvars.bound_contextvars(
        requested_start=requested.start.isoformat(),
        requested_end=requested.end.isoformat(),
    )


def _run_planned(
    root: str,
    settings: Settings,
    token: SecretStr,
    run: PipelineRun,
    planned: Plan,
    *,
    now: Callable[[], datetime],
    clock: Callable[[], float],
    sleep: Callable[[float], None],
) -> None:
    """Every chunk of the plan, between the `running` and the final `pipeline_runs` write."""
    counts = {pair.dataset.stream: StreamCounts() for pair in planned.pairs}
    # (dataset, zone) pairs for which some chunk had data.
    with_data: set[tuple[str, str]] = set()
    position: _Position | None = None
    try:
        record_run(root, settings, run)
        _log.info("ingest run planned", mode=run.mode.value)
        with httpx.Client() as http:
            # One client for the whole run, so the throttle holds per process (D-8, NFR-1).
            client = EntsoeClient(http, token, clock=clock, sleep=sleep)
            for pair in planned.pairs:
                for chunk in pair.chunks:
                    position = _Position(pair, chunk)
                    _ingest_chunk(
                        root, settings, client, run, planned, pair, chunk, counts, with_data, now
                    )
                    position = None
        # After every chunk ran, so that the other pairs' data and watermarks are committed (D-23).
        if run.mode is Mode.BACKFILL:
            _note_empty_pairs(planned, with_data, counts)
        else:
            _require_data(planned, with_data)
    except SystemExit:
        raise
    except BaseException as error:
        _record_failure(
            root,
            settings,
            replace(run, route_counts=counts),
            RunError.from_exception(
                error,
                position.pair.dataset.stream if position else None,
                position.chunk if position else None,
                _failure_detail(position, error),
            ),
            now(),
        )
        _log.error(
            "ingest run failed", **(position.fields() if position else {}), **error_fields(error)
        )
        raise

    # Outside the `try`: if this write fails the row stays `running` (design.md, known
    # limitation), and the error propagates.
    record_run(
        root,
        settings,
        replace(run, status=RunStatus.SUCCEEDED, finished_at=now(), route_counts=counts),
    )
    _log.info("ingest run succeeded", mode=run.mode.value)


def _ingest_chunk(
    root: str,
    settings: Settings,
    client: EntsoeClient,
    run: PipelineRun,
    planned: Plan,
    pair: PairPlan,
    chunk: TimeWindow,
    counts: dict[Stream, StreamCounts],
    with_data: set[tuple[str, str]],
    now: Callable[[], datetime],
) -> None:
    """One (dataset, zone, chunk), in the write order of the module docstring.

    `counts` is updated after each step, so that a failed run records what was written.
    """
    dataset, zone, stream = pair.dataset, pair.zone, pair.dataset.stream
    run_at = run.started_at

    body = client.fetch_chunk(dataset, zone, chunk)
    require_utf8(body)

    pages = append_bronze(
        open_bronze(root, dataset, settings),
        run.run_id,
        dataset,
        zone,
        chunk,
        body,
        planned.requested,
        planned.effective,
        now(),
    )
    _bump(counts, stream, pages=pages)

    if classify(body).kind is Kind.NO_DATA:
        _bump(counts, stream, chunks=1)
        _log.info("chunk has no data", **_Position(pair, chunk).fields(), pages=pages)
        return

    parsed = parse_chunk(dataset, zone, body)
    _bump(counts, stream, rows_fetched=parsed.rows_read)

    if parsed.quarantine:
        merge_quarantine(
            open_quarantine(root, dataset, settings), parsed.quarantine, run.run_id, run_at
        )
        _bump(counts, stream, quarantined=len(parsed.quarantine))

    check_quarantine_share(route_label(dataset, zone), parsed.rows_read, len(parsed.quarantine))

    inserted = updated = 0
    if parsed.silver:
        merged = merge_silver(
            open_silver(root, dataset, settings), dataset, parsed.silver, run.run_id, run_at
        )
        inserted, updated = merged.inserted, merged.updated
        _bump(counts, stream, inserted=inserted, updated=updated)

    # After silver: coverage, not values (FR-14). Only the part of the chunk before `end` counts.
    covered = coverage_chunk(chunk, planned.effective.end)
    has_data = covered is not None and any(
        covered.start <= row.period_start_utc < covered.end for row in parsed.silver
    )
    if covered is not None and has_data:
        advance_watermarks(
            root,
            settings,
            source=SOURCE,
            stream=stream,
            respondents=(zone.name,),
            chunk=covered,
            run_id=run.run_id,
            updated_at=run_at,
        )
        with_data.add((dataset.name, zone.name))
    _bump(counts, stream, chunks=1)

    _log.info(
        "chunk ingested",
        **_Position(pair, chunk).fields(),
        pages=pages,
        rows_fetched=parsed.rows_read,
        inserted=inserted,
        updated=updated,
        quarantined=len(parsed.quarantine),
        has_data=has_data,
    )


def _bump(
    counts: dict[Stream, StreamCounts],
    stream: Stream,
    *,
    chunks: int = 0,
    pages: int = 0,
    rows_fetched: int = 0,
    inserted: int = 0,
    updated: int = 0,
    quarantined: int = 0,
) -> None:
    current = counts[stream]
    counts[stream] = replace(
        current,
        chunks=current.chunks + chunks,
        pages=current.pages + pages,
        rows_fetched=current.rows_fetched + rows_fetched,
        inserted=current.inserted + inserted,
        updated=current.updated + updated,
        quarantined=current.quarantined + quarantined,
    )


def _empty_pairs(planned: Plan, with_data: set[tuple[str, str]]) -> list[tuple[str, str]]:
    """The (dataset, zone) names, in run order, of the pairs without data in any chunk."""
    return [
        (pair.dataset.name, pair.zone.name)
        for pair in planned.pairs
        if (pair.dataset.name, pair.zone.name) not in with_data
    ]


def _require_data(planned: Plan, with_data: set[tuple[str, str]]) -> None:
    """D-17, D-23: fail a regular run, naming every pair with no data over its whole window."""
    empty = _empty_pairs(planned, with_data)
    if empty:
        raise NoDataError(empty)


def _failure_detail(position: _Position | None, error: BaseException) -> str | None:
    """Config-only text for `RunError.detail`: the zone of a failed chunk, or the empty pairs.

    For a quarantine share over the limit it adds the share (route name and counts only, AC-14).
    """
    if position is not None:
        if isinstance(error, QuarantineShareError):
            return f"{position.detail()}; {error}"
        return position.detail()
    return error.detail if isinstance(error, NoDataError) else None


def _note_empty_pairs(
    planned: Plan, with_data: set[tuple[str, str]], counts: dict[Stream, StreamCounts]
) -> None:
    """D-35: log, and record in `route_counts`, each pair of a backfill with no data at all.

    Names come from configuration only. The run still succeeds.
    """
    for pair in planned.pairs:
        if (pair.dataset.name, pair.zone.name) in with_data:
            continue
        stream = pair.dataset.stream
        counts[stream] = replace(
            counts[stream], empty_zones=(*counts[stream].empty_zones, pair.zone.name)
        )
        _log.warning(
            "no data over the whole window of a backfill; a wrong EIC code answers the same way",
            dataset=pair.dataset.name,
            zone=pair.zone.name,
        )


def _record_failure(
    root: str, settings: Settings, run: PipelineRun, error: RunError, finished_at: datetime
) -> None:
    """Record the run as `failed`. A failure to do so is logged and never replaces `error`.

    `BaseException` too: a second Ctrl+C or a panic while recording must not take the place of
    the error that stopped the run.
    """
    try:
        record_run(
            root,
            settings,
            replace(run, status=RunStatus.FAILED, finished_at=finished_at, error=error),
        )
    except SystemExit:
        raise
    except BaseException as record_error:
        _log.error("could not record the failed run", error_type=type(record_error).__name__)
