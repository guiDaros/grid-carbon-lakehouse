"""Alerts and their de-duplication state, `ops/alerts` (specs/006, FR-7, FR-8; D-19 to D-29).

One row per alert key. A condition that is seen and not yet told is sent; while it lasts it is
sent again every `REPEAT_AFTER`; when it clears one "resolved" message is sent. A message that
could not be delivered is tried again by the next run. The state is written after the send, so
a killed process repeats a message rather than losing it.

The state is per key; the messages are not always. The series of one run that are due under the
same heading share one message (D-29), and a reaped run is told with the number of its reaped
child runs, which send nothing themselves (D-28).

Messages and rows are built from our own names, codes, times and counts: never from an
exception message, a response or a data value (NFR-3, specs/003 D-27).

Every function here is best effort: it logs what goes wrong and never raises an `Exception`,
so an alert cannot fail the run it reports on.

The webhook URL only decides whether a message is sent. Without it, one warning says so;
`after_hourly` still checks freshness, logs it and records it (specs/006, D-42), and nothing
else is read or written.

The caller holds the run lock, except `note_contention`, whose caller was refused it. Writes
are `MERGE`s on `alert_key`, so two writers of one key conflict and one retries.
"""

from collections import Counter
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Final, cast

import httpx
import structlog
from arro3.core import Array, DataType
from deltalake import DeltaTable, Schema
from deltalake import Field as DeltaField
from deltalake.schema import PrimitiveType

from gridcarbon import freshness
from gridcarbon.arrow import string_field, strings, table_from, timestamps
from gridcarbon.config import Settings
from gridcarbon.delta_io import (
    Update,
    any_distinct,
    create_if_missing,
    merge,
    read_rows,
    retry_on_conflict,
)
from gridcarbon.ops import OPS_COMMIT_ATTEMPTS, RunStatus, pipeline_runs_uri
from gridcarbon.storage import Layer, delta_storage_options, table_uri
from gridcarbon.webhook import Webhook, WebhookError

# D-20, D-22, D-23. All proposed.
REPEAT_AFTER: Final = timedelta(hours=24)
CONTENTION_THRESHOLD: Final = 3
ABANDONED_LOOKBACK: Final = timedelta(hours=24)
# Discord refuses a longer `content`.
MAX_MESSAGE_CHARS: Final = 2000

_HOURLY: Final = "hourly"
_CONTENTION_KEY: Final = "lock_contention"
_NOT_ATTEMPTED: Final = "not attempted: an earlier message failed"

_log = structlog.get_logger(__name__)


class Kind(StrEnum):
    STEP = "step_failed"
    FRESHNESS = "freshness"
    ABANDONED = "abandoned_run"
    CONTENTION = "lock_contention"


class State(StrEnum):
    # Seen, below the threshold: nothing to tell yet (lock contention only).
    PENDING = "pending"
    OPEN = "open"
    RESOLVED = "resolved"


@dataclass(frozen=True)
class Observation:
    """What one run saw about one alert key: the condition holds (`active`) or does not."""

    key: str
    kind: Kind
    source: str
    series: str
    condition: str
    run_id: str
    active: bool
    lag_seconds: int | None = None
    # Abandoned runs only: the reaped child runs this one speaks for.
    children: int = 0


@dataclass(frozen=True)
class AlertRow:
    """One row of `ops/alerts`, in column order."""

    alert_key: str
    kind: str
    source: str
    series: str
    status: str
    condition: str
    run_id: str
    lag_seconds: int | None
    occurrences: int
    opened_at: datetime
    last_sent_at: datetime | None
    resolved_at: datetime | None
    send_error: str | None
    updated_at: datetime


@dataclass(frozen=True)
class _Due:
    """A row whose message is due: what to write if it is delivered, and if it is not."""

    heading: str
    seen: Observation
    delivered: AlertRow
    undelivered: AlertRow


def _timestamp(name: str, *, nullable: bool = False) -> DeltaField:
    return DeltaField(name, PrimitiveType("timestamp"), nullable=nullable)


ALERTS_SCHEMA: Final = Schema(
    [
        string_field("alert_key"),
        string_field("kind"),
        string_field("source"),
        string_field("series"),
        string_field("status"),
        string_field("condition"),
        string_field("run_id"),
        DeltaField("lag_seconds", PrimitiveType("long"), nullable=True),
        DeltaField("occurrences", PrimitiveType("long"), nullable=False),
        _timestamp("opened_at"),
        _timestamp("last_sent_at", nullable=True),
        _timestamp("resolved_at", nullable=True),
        string_field("send_error", nullable=True),
        _timestamp("updated_at"),
    ]
)
_KEYS: Final[tuple[str, ...]] = ("alert_key",)
_COLUMNS: Final = tuple(field.name for field in ALERTS_SCHEMA.fields if field.name not in _KEYS)
_UPSERT: Final = Update(
    {column: f"source.{column}" for column in _COLUMNS}, when=any_distinct(*_COLUMNS)
)


@dataclass(frozen=True)
class StepOutcome:
    """One step of `run hourly` that ran."""

    command: str
    source: str
    run_id: str
    failed: bool


def alerts_uri(root: str) -> str:
    return table_uri(root, Layer.OPS, None, "alerts")


def after_hourly(
    root: str,
    settings: Settings,
    *,
    run_id: str,
    steps: Sequence[StepOutcome],
    now: Callable[[], datetime],
) -> None:
    """Check freshness, then alert on it, the steps and reaped runs; end any contention.

    The check runs with or without a webhook URL; without one only its result is recorded.
    """

    def evaluate() -> None:
        instant = now()
        checked = _freshness(root, settings, run_id, instant)
        if settings.alert_webhook_url is None:
            _warn_unset()
            _dispatch(root, settings, checked, now=instant)
            return
        observations = [
            _step(step.command, step.source, step.run_id, step.failed) for step in steps
        ]
        observations += checked
        reaped, children = _abandoned(root, settings, instant)
        observations += reaped
        observations.append(_contention(run_id, active=False))
        _dispatch(root, settings, observations, now=instant, children=children)

    _guarded(evaluate)


def after_reap(root: str, settings: Settings, *, now: Callable[[], datetime]) -> None:
    """Alert on the runs marked `abandoned`."""

    def evaluate() -> None:
        instant = now()
        reaped, children = _abandoned(root, settings, instant)
        _dispatch(root, settings, reaped, now=instant, children=children)

    _best_effort(settings, evaluate)


def note_contention(
    root: str, settings: Settings, *, run_id: str, now: Callable[[], datetime]
) -> None:
    """Count one `run hourly` refused by the lock; alert at `CONTENTION_THRESHOLD` in a row."""

    def count() -> None:
        instant = now()

        def increment() -> int:
            row = _read(root, settings).get(_CONTENTION_KEY)
            if row is None or row.status == State.RESOLVED:
                row = _new_row(_contention(run_id, active=True), State.PENDING, instant)
            row = replace(row, occurrences=row.occurrences + 1, run_id=run_id, updated_at=instant)
            _write(root, settings, [row])
            return row.occurrences

        if retry_on_conflict(increment, attempts=OPS_COMMIT_ATTEMPTS) >= CONTENTION_THRESHOLD:
            _dispatch(root, settings, [_contention(run_id, active=True)], now=instant)

    _best_effort(settings, count)


def send_test(settings: Settings, *, run_id: str) -> None:
    """Send one test message. Writes no state.

    Unlike the functions above it raises `WebhookError`: sending is all it is for.
    """
    url = settings.alert_webhook_url
    if url is None:
        _warn_unset()
        return
    with httpx.Client() as http:
        Webhook(url, http).send(f"[gridcarbon] TEST | alerting works | run: {run_id}")
    _log.info("test alert sent")


def _warn_unset() -> None:
    _log.warning("alerting skipped: GRIDCARBON_ALERT_WEBHOOK_URL is not set")


def _best_effort(settings: Settings, action: Callable[[], None]) -> None:
    """`_guarded`, and only if there is somewhere to send to."""
    if settings.alert_webhook_url is None:
        _warn_unset()
        return
    _guarded(action)


def _guarded(action: Callable[[], None]) -> None:
    try:
        action()
    except (KeyboardInterrupt, SystemExit):
        raise
    except BaseException as error:  # a pyo3 `PanicException` is not an `Exception`
        _log.error("alerting failed", error_type=type(error).__name__)


# --- observations -----------------------------------------------------------------------


def _step(command: str, source: str, run_id: str, failed: bool) -> Observation:
    return Observation(
        f"step:{command}", Kind.STEP, source, command, "failed", run_id, active=failed
    )


def _contention(run_id: str, *, active: bool) -> Observation:
    return Observation(
        _CONTENTION_KEY, Kind.CONTENTION, _HOURLY, "run lock", "contended", run_id, active
    )


def _freshness(root: str, settings: Settings, run_id: str, now: datetime) -> list[Observation]:
    """One per series, and one for the check itself, which failing would otherwise be silent."""
    check = "check freshness"
    try:
        results = freshness.check_freshness(root, settings, now=now)
    except Exception as error:
        _log.error("freshness check failed", error_type=type(error).__name__)
        return [_step(check, _HOURLY, run_id, failed=True)]
    observations = [_step(check, _HOURLY, run_id, failed=False)]
    for result in results:
        series = f"{result.dataset}/{result.zone}"
        lag = None if result.lag is None else int(result.lag.total_seconds())
        _log.info(
            "series freshness",
            series=f"{result.source}/{series}",
            status=result.status.value,
            lag_seconds=lag,
            sla_seconds=int(result.sla.total_seconds()),
            rule="min_lead" if result.lead else "max_lag",
        )
        observations.append(
            Observation(
                f"freshness:{result.source}/{series}",
                Kind.FRESHNESS,
                result.source,
                series,
                result.status.value,
                run_id,
                active=result.status is not freshness.Status.FRESH,
                lag_seconds=lag,
            )
        )
    return observations


def _abandoned(
    root: str, settings: Settings, now: datetime
) -> tuple[list[Observation], Mapping[str, int]]:
    """Runs marked `abandoned` lately, and the reaped child runs of each reaped parent.

    Read from the table rather than passed by the reaper, so that a process killed right after
    reaping loses no alert. A child of a reaped parent has no observation of its own (D-28).
    """
    uri = pipeline_runs_uri(root)
    options = delta_storage_options(uri, settings).get_secret_value()
    if not DeltaTable.is_deltatable(uri, storage_options=options):
        return [], {}
    reaped = [
        run
        for run in read_rows(DeltaTable(uri, storage_options=options))
        if run["status"] == RunStatus.ABANDONED.value
    ]
    reaped_ids = {str(run["run_id"]) for run in reaped}
    children = Counter(
        str(run["parent_run_id"]) for run in reaped if str(run["parent_run_id"]) in reaped_ids
    )
    observations = []
    for run in reaped:
        finished = run["finished_at"]
        if (
            str(run["parent_run_id"]) not in reaped_ids
            and isinstance(finished, datetime)
            and now - finished <= ABANDONED_LOOKBACK
        ):
            run_id = str(run["run_id"])
            observations.append(
                Observation(
                    f"abandoned:{run_id}",
                    Kind.ABANDONED,
                    str(run["source"]),
                    str(run["command"]),
                    "abandoned",
                    run_id,
                    active=True,
                    children=children[run_id],
                )
            )
    return sorted(observations, key=lambda observation: observation.key), {
        f"abandoned:{run_id}": count for run_id, count in children.items()
    }


# --- de-duplication ---------------------------------------------------------------------


def _dispatch(
    root: str,
    settings: Settings,
    observations: Sequence[Observation],
    *,
    now: datetime,
    children: Mapping[str, int] | None = None,
) -> None:
    rows = _read(root, settings)
    seen = {observation.key for observation in observations}
    # A reaped run is an event: one still untold is told even after it left the lookback.
    pending = [
        Observation(
            row.alert_key,
            Kind.ABANDONED,
            row.source,
            row.series,
            row.condition,
            row.run_id,
            active=True,
            children=(children or {}).get(row.alert_key, 0),
        )
        for row in rows.values()
        if row.kind == Kind.ABANDONED and row.status == State.OPEN and row.alert_key not in seen
    ]
    changed: list[AlertRow] = []
    # One entry per message, in the order first seen: every series due under one heading
    # together (D-29), everything else by itself.
    messages: dict[tuple[str, str], list[_Due]] = {}
    for observation in [*observations, *pending]:
        outcome = _advance(rows.get(observation.key), observation, now)
        if isinstance(outcome, _Due):
            group = observation.key
            if observation.kind is Kind.FRESHNESS:
                group = Kind.FRESHNESS.value
            messages.setdefault((outcome.heading, group), []).append(outcome)
        elif outcome is not None:
            changed.append(outcome)
    if settings.alert_webhook_url is None:
        # Nothing to send to. What is due stays untold, and is written only when it is new or
        # its condition changed, so that a lasting one does not add a commit every run.
        changed += [
            item.undelivered
            for due in messages.values()
            for item in due
            if _is_news(rows.get(item.seen.key), item.undelivered)
        ]
    else:
        with _sender(settings) as send:
            for due in messages.values():
                failure = send(_text(due))
                changed += [
                    item.delivered
                    if failure is None
                    else replace(item.undelivered, send_error=failure)
                    for item in due
                ]
    if changed:
        written = [replace(row, updated_at=now) for row in changed]
        retry_on_conflict(lambda: _write(root, settings, written), attempts=OPS_COMMIT_ATTEMPTS)


def _is_news(before: AlertRow | None, after: AlertRow) -> bool:
    return before is None or (before.status, before.condition) != (after.status, after.condition)


def _advance(row: AlertRow | None, seen: Observation, now: datetime) -> AlertRow | _Due | None:
    """What one key needs: a message (`_Due`), a silent write (a row) or nothing (`None`)."""
    one_shot = seen.kind is Kind.ABANDONED
    if not seen.active:
        if row is None or row.status == State.RESOLVED:
            return None
        resolved = replace(
            row,
            status=State.RESOLVED,
            run_id=seen.run_id,
            resolved_at=now,
            occurrences=0,
            send_error=None,
        )
        if row.last_sent_at is None:  # nobody was told, so there is nothing to take back
            return resolved
        return _Due("RESOLVED", seen, delivered=resolved, undelivered=row)

    if row is None or (row.status == State.RESOLVED and not one_shot):
        row = _new_row(seen, State.OPEN, now)
    elif row.status == State.RESOLVED:
        return None
    if row.last_sent_at is not None and now - row.last_sent_at < REPEAT_AFTER:
        return None
    heading = "ALERT" if row.last_sent_at is None else "STILL OPEN"
    row = replace(
        row,
        status=State.OPEN,
        condition=seen.condition,
        run_id=seen.run_id,
        lag_seconds=seen.lag_seconds,
        send_error=None,
    )
    delivered = replace(row, last_sent_at=now)
    if one_shot:
        delivered = replace(delivered, status=State.RESOLVED, resolved_at=now)
    return _Due(heading, seen, delivered=delivered, undelivered=row)


def _new_row(seen: Observation, state: State, now: datetime) -> AlertRow:
    return AlertRow(
        alert_key=seen.key,
        kind=seen.kind,
        source=seen.source,
        series=seen.series,
        status=state,
        condition=seen.condition,
        run_id=seen.run_id,
        lag_seconds=seen.lag_seconds,
        occurrences=0,
        opened_at=now,
        last_sent_at=None,
        resolved_at=None,
        send_error=None,
        updated_at=now,
    )


def _text(due: Sequence[_Due]) -> str:
    """The one message that tells `due`, which shares a heading and, if several, is freshness."""
    heading, first = due[0].heading, due[0].seen
    resolved = heading == "RESOLVED"
    if first.kind is not Kind.FRESHNESS:
        parts = [f"[gridcarbon] {heading}", _fields(first, "ok" if resolved else first.condition)]
        parts.append(f"run: {first.run_id}")
        if first.children:
            noun = "run" if first.children == 1 else "runs"
            parts.append(f"+{first.children} child {noun}")
        return " | ".join(parts)
    header = f"[gridcarbon] {heading} | freshness | {len(due)} series | run: {first.run_id}"
    lines = [_fields(item.seen, "fresh" if resolved else item.seen.condition) for item in due]
    return _fit(header, lines)


def _fields(seen: Observation, status: str) -> str:
    parts = [f"source: {seen.source}", f"series: {seen.series}", f"status: {status}"]
    if seen.lag_seconds is not None:
        # A negative lag: the newest period is still ahead (day-ahead prices).
        name = "lag" if seen.lag_seconds >= 0 else "lead"
        parts.append(f"{name}: {abs(seen.lag_seconds) / 3600:.1f} h")
    return " | ".join(parts)


def _fit(header: str, lines: Sequence[str]) -> str:
    """The header and one line per item, cut to `MAX_MESSAGE_CHARS` with `+N more`."""
    text = "\n".join([header, *lines])
    kept = len(lines)
    while len(text) > MAX_MESSAGE_CHARS and kept > 0:
        kept -= 1
        text = "\n".join([header, *lines[:kept], f"+{len(lines) - kept} more"])
    return text


@contextmanager
def _sender(settings: Settings) -> Iterator[Callable[[str], str | None]]:
    """Yield `send(text)`, which returns why it failed, or `None`.

    After one failure it sends nothing more: a webhook that is down must not hold the run
    lock through the retries of every alert.
    """
    url = settings.alert_webhook_url
    if url is None:
        raise RuntimeError("alerting without a webhook URL")
    broken = False
    with httpx.Client() as http:

        def send(text: str) -> str | None:
            nonlocal broken
            if broken:
                return _NOT_ATTEMPTED
            try:
                Webhook(url, http).send(text)
            except WebhookError as error:
                broken = True
                _log.error("alert not sent", error=str(error))
                return str(error)
            _log.info("alert sent")
            return None

        yield send


# --- the table --------------------------------------------------------------------------


def _read(root: str, settings: Settings) -> dict[str, AlertRow]:
    uri = alerts_uri(root)
    options = delta_storage_options(uri, settings).get_secret_value()
    if not DeltaTable.is_deltatable(uri, storage_options=options):
        return {}
    table = create_if_missing(uri, ALERTS_SCHEMA, settings)
    # The columns of the checked schema are the fields of `AlertRow`; `object` is their type.
    rows = [AlertRow(**row) for row in read_rows(table)]  # type: ignore[arg-type]
    return {row.alert_key: row for row in rows}


def _write(root: str, settings: Settings, rows: Sequence[AlertRow]) -> None:
    values = [asdict(row) for row in rows]
    columns = []
    for field in ALERTS_SCHEMA.fields:
        column = [value[field.name] for value in values]
        if field.type == PrimitiveType("timestamp"):
            columns.append(timestamps(cast("list[datetime | None]", column)))
        elif field.type == PrimitiveType("long"):
            columns.append(Array(cast("list[int | None]", column), DataType.int64()))
        else:
            columns.append(strings(cast("list[str | None]", column)))
    table = create_if_missing(alerts_uri(root), ALERTS_SCHEMA, settings)
    merge(table, table_from(ALERTS_SCHEMA, columns), _KEYS, _UPSERT)
