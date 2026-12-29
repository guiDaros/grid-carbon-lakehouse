"""The run skeleton shared by every ingestion (specs/004, D-15).

Moved from the EIA and ENTSO-E `ingest.py`. It owns what a run does around its chunks:

- the run context (`run_id`, `source`, the requested window and the effective window);
- planning, with a `failed` row in `ops.pipeline_runs` if it fails;
- the `running` row before the chunks and the `succeeded` or `failed` row after them;
- the failure record and its log line.

Each source keeps its plan, its client, its chunk loop and write order, its counts and its safe
error types. `read_coverage`, `record_run` and the logger are passed in by the source's
`ingest.py`, so that log lines keep the source's logger name.

`NoDataError` and the empty-pair helpers are the end-of-run step of a source that checks for data
(specs/003, D-17, D-23, D-35). A "pair" is a (stream, respondent) from configuration.
"""

from collections.abc import Callable, Mapping, Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Protocol

import structlog

from gridcarbon.config import Settings
from gridcarbon.coverage import Mode, Stream
from gridcarbon.logging import run_context
from gridcarbon.ops import PipelineRun, RunError, RunStatus, StreamCounts
from gridcarbon.windows import TimeWindow


class Planned(Protocol):
    """What the skeleton needs from a source's plan."""

    @property
    def effective(self) -> TimeWindow: ...


class Position(Protocol):
    """Where a run is, for the failure record and the log: a stream and one of its chunks."""

    @property
    def stream(self) -> Stream: ...

    @property
    def chunk(self) -> TimeWindow: ...

    def fields(self) -> dict[str, object]:
        """Log fields, from our own values only."""
        ...


@dataclass
class RunState[Q: Position]:
    """What a source's chunk loop updates as it goes, so that a failed run records it.

    `position` is set while a chunk is being ingested and `None` otherwise.
    """

    counts: dict[Stream, StreamCounts]
    position: Q | None = None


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


def utc_now() -> datetime:
    return datetime.now(UTC)


def error_fields(
    error: BaseException, safe_message_errors: tuple[type[BaseException], ...]
) -> dict[str, object]:
    """The only fields of an error that may be logged: its class and, if safe, its message."""
    fields: dict[str, object] = {"error_type": type(error).__name__}
    if isinstance(error, safe_message_errors):
        fields["error"] = str(error)
    return fields


def run_pipeline[P: Planned, Q: Position](
    root: str,
    settings: Settings,
    *,
    source: str,
    command: str,
    run_id: str,
    requested: TimeWindow | None,
    now: Callable[[], datetime],
    log: structlog.stdlib.BoundLogger,
    read_coverage: Callable[[str, Settings, str], Mapping[tuple[str, str], datetime]],
    record_run: Callable[[str, Settings, PipelineRun], None],
    plan: Callable[[TimeWindow | None, datetime, Mapping[tuple[str, str], datetime]], P],
    streams: Callable[[P], Sequence[Stream]],
    execute: Callable[[PipelineRun, P, RunState[Q]], None],
    error_fields: Callable[[BaseException], dict[str, object]],
    failure_detail: Callable[[Q | None, BaseException], str | None] | None = None,
    parent_run_id: str | None = None,
) -> None:
    """Run one ingestion: a backfill of `requested`, or a regular run if it is `None`.

    `execute` does every chunk of the plan, and any end-of-run step, updating its `RunState`.
    Returns when it returns and the run is recorded as `succeeded`. Otherwise the run is recorded
    as `failed` (best effort), logged and its error re-raised, `KeyboardInterrupt` and other
    `BaseException`s included.

    `now` is read for the run time, which plans the window and is `started_at`, and again for
    `finished_at`. `failure_detail` returns configuration-only text for `RunError.detail`.
    """
    run_at = now()
    mode = Mode.REGULAR if requested is None else Mode.BACKFILL
    run = PipelineRun(
        run_id=run_id,
        source=source,
        command=command,
        mode=mode,
        status=RunStatus.RUNNING,
        started_at=run_at,
        requested=requested,
        parent_run_id=parent_run_id,
    )
    with run_context(run_id=run_id, source=source), _requested_context(requested):
        try:
            # A backfill does not read coverage.
            coverage = read_coverage(root, settings, source) if requested is None else {}
            planned = plan(requested, run_at, coverage)
        except SystemExit:
            raise
        except BaseException as error:
            record_failure(
                root, settings, run, RunError.from_exception(error), now(), record_run, log
            )
            log.error("ingest run failed", mode=mode.value, **error_fields(error))
            raise

        with run_context(
            run_id=run_id,
            source=source,
            window_start=planned.effective.start,
            window_end=planned.effective.end,
        ):
            _run_planned(
                root,
                settings,
                replace(run, effective=planned.effective),
                planned,
                now=now,
                log=log,
                record_run=record_run,
                streams=streams,
                execute=execute,
                error_fields=error_fields,
                failure_detail=failure_detail,
            )


def _requested_context(requested: TimeWindow | None) -> AbstractContextManager[object]:
    """Binds `requested_start` and `requested_end` in a backfill, nothing in a regular run."""
    if requested is None:
        return structlog.contextvars.bound_contextvars()
    return structlog.contextvars.bound_contextvars(
        requested_start=requested.start.isoformat(),
        requested_end=requested.end.isoformat(),
    )


def _run_planned[P: Planned, Q: Position](
    root: str,
    settings: Settings,
    run: PipelineRun,
    planned: P,
    *,
    now: Callable[[], datetime],
    log: structlog.stdlib.BoundLogger,
    record_run: Callable[[str, Settings, PipelineRun], None],
    streams: Callable[[P], Sequence[Stream]],
    execute: Callable[[PipelineRun, P, RunState[Q]], None],
    error_fields: Callable[[BaseException], dict[str, object]],
    failure_detail: Callable[[Q | None, BaseException], str | None] | None,
) -> None:
    """Every chunk of the plan, between the `running` and the final `pipeline_runs` write."""
    state: RunState[Q] = RunState(counts={stream: StreamCounts() for stream in streams(planned)})
    try:
        record_run(root, settings, run)
        log.info("ingest run planned", mode=run.mode.value)
        execute(run, planned, state)
    except SystemExit:
        raise
    except BaseException as error:
        position = state.position
        record_failure(
            root,
            settings,
            replace(run, route_counts=state.counts),
            RunError.from_exception(
                error,
                position.stream if position else None,
                position.chunk if position else None,
                failure_detail(position, error) if failure_detail else None,
            ),
            now(),
            record_run,
            log,
        )
        log.error(
            "ingest run failed", **(position.fields() if position else {}), **error_fields(error)
        )
        raise

    # Outside the `try`: if this write fails the row stays `running` (known limitation), and the
    # error propagates.
    record_run(
        root,
        settings,
        replace(run, status=RunStatus.SUCCEEDED, finished_at=now(), route_counts=state.counts),
    )
    log.info("ingest run succeeded", mode=run.mode.value)


def empty_pairs(
    pairs: Sequence[tuple[Stream, str]], with_data: set[tuple[str, str]]
) -> list[tuple[Stream, str]]:
    """The pairs, in run order, without data in any chunk. `with_data` holds (route, respondent)."""
    return [
        (stream, respondent)
        for stream, respondent in pairs
        if (stream.route, respondent) not in with_data
    ]


def require_data(pairs: Sequence[tuple[Stream, str]], with_data: set[tuple[str, str]]) -> None:
    """D-17, D-23: fail a regular run, naming every pair with no data over its whole window."""
    empty = empty_pairs(pairs, with_data)
    if empty:
        raise NoDataError([(stream.route, respondent) for stream, respondent in empty])


def note_empty_pairs(
    pairs: Sequence[tuple[Stream, str]],
    with_data: set[tuple[str, str]],
    counts: dict[Stream, StreamCounts],
    *,
    log: structlog.stdlib.BoundLogger,
    message: str,
) -> None:
    """D-35: log, and record in `route_counts`, each pair of a backfill with no data at all.

    Names come from configuration only. The run still succeeds.
    """
    for stream, respondent in empty_pairs(pairs, with_data):
        counts[stream] = replace(
            counts[stream], empty_zones=(*counts[stream].empty_zones, respondent)
        )
        log.warning(message, dataset=stream.route, zone=respondent)


def record_failure(
    root: str,
    settings: Settings,
    run: PipelineRun,
    error: RunError,
    finished_at: datetime,
    record_run: Callable[[str, Settings, PipelineRun], None],
    log: structlog.stdlib.BoundLogger,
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
        log.error("could not record the failed run", error_type=type(record_error).__name__)
