"""Operational tables: coverage watermarks and pipeline runs (specs/002, T9a and T9b).

Both are Delta tables under `ops/` (ADR-0010), written by `MERGE` only, so that a concurrent
write raises a commit conflict and is retried (D-43). `D-n`, `FR-n` and `AC-n` refer to
`specs/002-eia-ingestion/requirements.md`; the layouts are in design.md "Data contracts".

- `ops/watermarks`: one row per (source, route, respondent) of a realised stream, holding
  `covered_through`, the start of the last hour fetched and merged (D-38). It records coverage,
  not values. The rule is `coverage.advance`; `advance_watermarks` applies it and must be called
  only after the chunk's silver `MERGE` succeeded or was skipped for lack of rows. The forecast
  stream writes nothing.
- `ops/pipeline_runs`: one row per run, `MERGE` on `run_id` (FR-12, D-33). A run writes it as
  `running` after planning and again when it ends; a run whose planning failed writes it once.
  `parent_run_id` (specs/006) links the steps of `run hourly` to its row. `reap_stale_runs`
  closes the rows that a killed process left `running`.

All timestamps are timezone-aware UTC.
"""

import json
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Final, cast

import structlog
from arro3.core import Table
from deltalake import DeltaTable, Schema
from deltalake import Field as DeltaField
from deltalake.schema import PrimitiveType

from gridcarbon.arrow import string_field, strings, table_from, timestamps
from gridcarbon.config import Settings
from gridcarbon.coverage import (
    AdvanceOutcome,
    CoverageAdvance,
    Mode,
    Stream,
    advance,
)
from gridcarbon.delta_io import (
    Update,
    any_distinct,
    create_if_missing,
    merge,
    read_rows,
    retry_on_conflict,
)
from gridcarbon.storage import Layer, delta_storage_options, table_uri
from gridcarbon.windows import TimeWindow

_log = structlog.get_logger(__name__)


# Design choice: attempts for an ops `MERGE` that hits a Delta commit conflict.
OPS_COMMIT_ATTEMPTS: Final = 5


def _timestamp(name: str, *, nullable: bool = False) -> DeltaField:
    return DeltaField(name, PrimitiveType("timestamp"), nullable=nullable)


WATERMARKS_SCHEMA: Final = Schema(
    [
        string_field("source"),
        string_field("route"),
        string_field("respondent"),
        _timestamp("covered_through"),
        _timestamp("updated_at"),
        string_field("run_id"),
    ]
)
WATERMARK_KEYS: Final[tuple[str, ...]] = ("source", "route", "respondent")

PIPELINE_RUNS_SCHEMA: Final = Schema(
    [
        string_field("run_id"),
        string_field("source"),
        string_field("command"),
        string_field("mode"),
        string_field("status"),
        _timestamp("requested_start", nullable=True),
        _timestamp("requested_end", nullable=True),
        _timestamp("effective_start", nullable=True),
        _timestamp("effective_end", nullable=True),
        _timestamp("started_at"),
        _timestamp("finished_at", nullable=True),
        string_field("route_counts"),
        string_field("error_summary", nullable=True),
        # Last, because a table written before specs/006 gets it added at the end.
        string_field("parent_run_id", nullable=True),
    ]
)
PIPELINE_RUNS_KEYS: Final[tuple[str, ...]] = ("run_id",)

# Second line of defence behind `coverage.advance`: the `MERGE` itself only moves forward.
_FORWARD_ONLY: Final = Update(
    {
        "covered_through": "source.covered_through",
        "updated_at": "source.updated_at",
        "run_id": "source.run_id",
    },
    when="(source.`covered_through` > target.`covered_through`)",
)

# What the end of a run adds to its row. The rest is set by the first write and kept.
_RUN_COLUMNS_THAT_CHANGE: Final = (
    "status",
    "effective_start",
    "effective_end",
    "finished_at",
    "route_counts",
    "error_summary",
)
_RUN_END: Final = Update(
    {column: f"source.{column}" for column in _RUN_COLUMNS_THAT_CHANGE},
    when=any_distinct(*_RUN_COLUMNS_THAT_CHANGE),
)


class RunStatus(StrEnum):
    """`ops.pipeline_runs.status`."""

    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    # Written by the reaper only (specs/006, D-9).
    ABANDONED = "abandoned"


_ABANDONED_SUMMARY: Final = "run abandoned: left running while no command held the run lock"
_ABANDON: Final = Update(
    {column: f"source.{column}" for column in ("status", "finished_at", "error_summary")},
    when="(target.`status` = 'running')",
)


@dataclass(frozen=True)
class StreamCounts:
    """Counts of one stream in a run. `rows_fetched` is the sum of `ParsedChunk.rows_read`.

    `empty_zones` (specs/003, D-35) names the respondents that had no data over the whole window
    of a backfill; config values only. It is written to `route_counts` only when not empty, so
    the rows of a source that never sets it are unchanged.

    `skipped_hours` (specs/004, D-10) is zone -> chunk start -> hours skipped for a `null`; present
    only for a zone and chunk with at least one, and left out of the JSON like `empty_zones`.

    `deleted` and `null_hours` (specs/005, FR-14) are set by `publish gold` only: rows deleted from
    a gold table, and zone -> hours of the window whose generation is `null` because a series is
    incomplete (D-18). Left out of the JSON when `None` and when empty.
    """

    chunks: int = 0
    pages: int = 0
    rows_fetched: int = 0
    inserted: int = 0
    updated: int = 0
    quarantined: int = 0
    empty_zones: tuple[str, ...] = ()
    skipped_hours: Mapping[str, Mapping[str, int]] = field(default_factory=dict)
    deleted: int | None = None
    null_hours: Mapping[str, int] = field(default_factory=dict)


@dataclass(frozen=True)
class RunError:
    """Why a run failed, built so that it cannot carry a URL, a body or an exception message.

    Only the exception class name, the stream, the chunk and the HTTP status are kept (NFR-3).
    `detail` (specs/003) is text the caller builds from configuration values alone, such as a zone
    name; never from an exception, a response or user input.
    """

    error_type: str
    stream: Stream | None = None
    chunk: TimeWindow | None = None
    status_code: int | None = None
    detail: str | None = None

    @classmethod
    def from_exception(
        cls,
        error: BaseException,
        stream: Stream | None = None,
        chunk: TimeWindow | None = None,
        detail: str | None = None,
    ) -> "RunError":
        """Take the class name and, if it has an integer `status_code`, that; nothing else."""
        status = getattr(error, "status_code", None)
        return cls(
            error_type=type(error).__name__,
            stream=stream,
            chunk=chunk,
            status_code=status if isinstance(status, int) else None,
            detail=detail,
        )

    def summary(self) -> str:
        parts = [f"run failed: {self.error_type}"]
        if self.stream is not None:
            parts.append(f"stream {stream_name(self.stream)}")
        if self.detail is not None:
            parts.append(self.detail)
        if self.chunk is not None:
            start, end = self.chunk.start.isoformat(), self.chunk.end.isoformat()
            parts.append(f"chunk [{start}, {end})")
        if self.status_code is not None:
            parts.append(f"status {self.status_code}")
        return "; ".join(parts)


@dataclass(frozen=True)
class PipelineRun:
    """One row of `ops.pipeline_runs`, as known at the time of a write.

    `requested` is `None` in a regular run; `effective` is `None` if planning failed.
    `finished_at` is set exactly when the run has ended, `error` exactly when it failed.
    """

    run_id: str
    source: str
    command: str
    mode: Mode
    status: RunStatus
    started_at: datetime
    requested: TimeWindow | None = None
    effective: TimeWindow | None = None
    finished_at: datetime | None = None
    route_counts: Mapping[Stream, StreamCounts] = field(default_factory=dict)
    error: RunError | None = None
    parent_run_id: str | None = None

    def __post_init__(self) -> None:
        if (self.finished_at is None) != (self.status is RunStatus.RUNNING):
            raise ValueError("finished_at is set exactly when the status is not running")
        if (self.error is None) == (self.status is RunStatus.FAILED):
            raise ValueError("an error is given exactly when the status is failed")
        _require_utc("started_at", self.started_at)
        if self.finished_at is not None:
            _require_utc("finished_at", self.finished_at)


def stream_name(stream: Stream) -> str:
    """The key of a stream in `route_counts`: the route, with `:forecast` for the `DF` one."""
    return f"{stream.route}:forecast" if stream.forecast else stream.route


def watermarks_uri(root: str) -> str:
    return table_uri(root, Layer.OPS, None, "watermarks")


def pipeline_runs_uri(root: str) -> str:
    return table_uri(root, Layer.OPS, None, "pipeline_runs")


# --- watermarks -------------------------------------------------------------------------


def read_coverage(root: str, settings: Settings, source: str) -> dict[tuple[str, str], datetime]:
    """`covered_through` by (route, respondent) of `source`: the input of `planner.plan`.

    Empty if there is no watermarks table yet; reading never creates it (AC-14).
    """
    uri = watermarks_uri(root)
    options = delta_storage_options(uri, settings).get_secret_value()
    if not DeltaTable.is_deltatable(uri, storage_options=options):
        return {}
    return _coverage(read_rows(create_if_missing(uri, WATERMARKS_SCHEMA, settings)), source)


def advance_watermarks(
    root: str,
    settings: Settings,
    *,
    source: str,
    stream: Stream,
    respondents: Sequence[str],
    chunk: TimeWindow,
    run_id: str,
    updated_at: datetime,
) -> dict[str, CoverageAdvance]:
    """Apply the coverage-advance rule (D-38) for `chunk` to each respondent of the stream.

    Call it only after the chunk's silver `MERGE` succeeded, or was skipped because the chunk
    has no rows. Returns what the rule decided for each respondent; empty for the forecast
    stream, which touches nothing. A watermark that does not advance is not written, so a rerun
    adds no commit. A disjoint chunk logs a warning.

    The rule is evaluated on the rows of the same table handle that runs the `MERGE`; after a
    commit conflict the table is reopened, read and evaluated again (D-42, D-43), at most
    `OPS_COMMIT_ATTEMPTS` times, then `CommitFailedError` propagates.
    """
    _require_utc("updated_at", updated_at)
    if stream.forecast:
        return {}

    def attempt() -> dict[str, CoverageAdvance]:
        table = create_if_missing(watermarks_uri(root), WATERMARKS_SCHEMA, settings)
        coverage = _coverage(read_rows(table), source)
        decisions = {
            respondent: advance(chunk, coverage.get((stream.route, respondent)))
            for respondent in respondents
        }
        moved = {
            respondent: decision.covered_through
            for respondent, decision in decisions.items()
            if decision.outcome is AdvanceOutcome.ADVANCED
        }
        if moved:
            data = _watermarks_table(source, stream.route, moved, run_id, updated_at)
            merge(table, data, WATERMARK_KEYS, _FORWARD_ONLY)
        return decisions

    decisions = retry_on_conflict(attempt, attempts=OPS_COMMIT_ATTEMPTS)
    # Logged once, for the attempt that held.
    for respondent, decision in decisions.items():
        if decision.outcome is AdvanceOutcome.DISJOINT:
            _log.warning(
                "disjoint chunk, coverage watermark unchanged",
                route=stream.route,
                respondent=respondent,
                covered_through=decision.covered_through.isoformat(),
                chunk_start=chunk.start.isoformat(),
            )
    return decisions


def _coverage(rows: Sequence[Mapping[str, object]], source: str) -> dict[tuple[str, str], datetime]:
    coverage: dict[tuple[str, str], datetime] = {}
    for row in rows:
        if row["source"] != source:
            continue
        covered = row["covered_through"]
        if not isinstance(covered, datetime):
            raise TypeError("covered_through is not a datetime")
        coverage[(str(row["route"]), str(row["respondent"]))] = covered
    return coverage


def _watermarks_table(
    source: str,
    route: str,
    covered: Mapping[str, datetime],
    run_id: str,
    updated_at: datetime,
) -> Table:
    count = len(covered)
    return table_from(
        WATERMARKS_SCHEMA,
        [
            strings([source] * count),
            strings([route] * count),
            strings(list(covered)),
            timestamps(list(covered.values())),
            timestamps([updated_at] * count),
            strings([run_id] * count),
        ],
    )


# --- pipeline runs ----------------------------------------------------------------------


def record_run(root: str, settings: Settings, run: PipelineRun) -> None:
    """Insert the row of `run.run_id`, or update it with how the run ended (FR-12).

    `source`, `command`, `mode`, `requested` and `started_at` keep the values of the first
    write. Writing the same state again adds no commit. Commit conflicts, e.g. with another
    run's row, are retried like those of the watermarks.
    """
    data = _pipeline_runs_table(run)

    def attempt() -> None:
        merge(_open_pipeline_runs(root, settings), data, PIPELINE_RUNS_KEYS, _RUN_END)

    retry_on_conflict(attempt, attempts=OPS_COMMIT_ATTEMPTS)


def reap_stale_runs(
    root: str,
    settings: Settings,
    *,
    now: datetime,
    older_than: timedelta,
    current_run_id: str,
) -> list[str]:
    """Mark as `abandoned` the rows left `running` for longer than `older_than`.

    Call it only while holding the run lock (`gridcarbon.lock`): that is what makes every
    `running` row but the caller's own a dead one. The row of `current_run_id` and those it is
    the parent of are never touched. Returns the run ids marked, sorted. Creates no table.
    """
    _require_utc("now", now)
    uri = pipeline_runs_uri(root)
    options = delta_storage_options(uri, settings).get_secret_value()
    if not DeltaTable.is_deltatable(uri, storage_options=options):
        return []

    def attempt() -> list[str]:
        table = _open_pipeline_runs(root, settings)
        stale = [
            {
                **row,
                "status": RunStatus.ABANDONED.value,
                "finished_at": now,
                "error_summary": _ABANDONED_SUMMARY,
            }
            for row in read_rows(table)
            if row["status"] == RunStatus.RUNNING.value
            and current_run_id not in (row["run_id"], row["parent_run_id"])
            and _age(row["started_at"], now) > older_than
        ]
        if stale:
            merge(table, _pipeline_runs_rows(stale), PIPELINE_RUNS_KEYS, _ABANDON)
        return sorted(str(row["run_id"]) for row in stale)

    return retry_on_conflict(attempt, attempts=OPS_COMMIT_ATTEMPTS)


def _age(started_at: object, now: datetime) -> timedelta:
    if not isinstance(started_at, datetime):
        raise TypeError("started_at is not a datetime")
    return now - started_at


def _open_pipeline_runs(root: str, settings: Settings) -> DeltaTable:
    """The table, created if missing; one from before specs/006 gets `parent_run_id` added."""
    uri = pipeline_runs_uri(root)
    options = delta_storage_options(uri, settings).get_secret_value()
    if DeltaTable.is_deltatable(uri, storage_options=options):
        table = DeltaTable(uri, storage_options=options)
        if "parent_run_id" not in [column.name for column in table.schema().fields]:
            table.alter.add_columns([string_field("parent_run_id", nullable=True)])
    return create_if_missing(uri, PIPELINE_RUNS_SCHEMA, settings)


def _counts_json(counts: StreamCounts) -> dict[str, object]:
    fields: dict[str, object] = asdict(counts)
    if not counts.empty_zones:
        del fields["empty_zones"]
    if not counts.skipped_hours:
        del fields["skipped_hours"]
    if counts.deleted is None:
        del fields["deleted"]
    if not counts.null_hours:
        del fields["null_hours"]
    return fields


def _pipeline_runs_table(run: PipelineRun) -> Table:
    counts = json.dumps(
        {stream_name(stream): _counts_json(value) for stream, value in run.route_counts.items()},
        separators=(",", ":"),
        sort_keys=True,
    )
    requested, effective = run.requested, run.effective
    return _pipeline_runs_rows(
        [
            {
                "run_id": run.run_id,
                "source": run.source,
                "command": run.command,
                "mode": run.mode.value,
                "status": run.status.value,
                "requested_start": requested.start if requested else None,
                "requested_end": requested.end if requested else None,
                "effective_start": effective.start if effective else None,
                "effective_end": effective.end if effective else None,
                "started_at": run.started_at,
                "finished_at": run.finished_at,
                "route_counts": counts,
                "error_summary": run.error.summary() if run.error else None,
                "parent_run_id": run.parent_run_id,
            }
        ]
    )


def _pipeline_runs_rows(rows: Sequence[Mapping[str, object]]) -> Table:
    columns = []
    for column in PIPELINE_RUNS_SCHEMA.fields:
        values = [row[column.name] for row in rows]
        if column.type == PrimitiveType("timestamp"):
            # `cast`: the rows are ours, or were read from this table.
            columns.append(timestamps(cast("list[datetime | None]", values)))
        else:
            columns.append(strings(cast("list[str | None]", values)))
    return table_from(PIPELINE_RUNS_SCHEMA, columns)


# --- Arrow ------------------------------------------------------------------------------


def _require_utc(name: str, instant: datetime) -> None:
    if instant.utcoffset() != timedelta(0):
        raise ValueError(f"{name} must be a timezone-aware UTC datetime")
