"""`run hourly`: reap stale runs, ingest the three sources, publish gold (specs/006, D-3).

The caller holds the run lock (`gridcarbon.lock`). Each step is the same function the command of
the same name calls, with its own `run_id` and the hourly run's as `parent_run_id`. A step that
fails does not stop the others; publish works with whatever silver holds. The hourly run has its
own row in `ops.pipeline_runs` and fails if any step did.
"""

from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from typing import Final
from uuid import uuid4

import structlog

from gridcarbon import alerts
from gridcarbon import run as pipeline
from gridcarbon.config import Settings
from gridcarbon.coverage import Mode
from gridcarbon.gold import publish as gold
from gridcarbon.lock import RunLock
from gridcarbon.logging import run_context
from gridcarbon.ops import PipelineRun, RunError, RunStatus, reap_stale_runs, record_run
from gridcarbon.sources.eia import ingest as eia
from gridcarbon.sources.entsoe import ingest as entsoe
from gridcarbon.sources.openmeteo import ingest as openmeteo

SOURCE: Final = "hourly"
COMMAND: Final = "run hourly"
# D-10. Far above an ingest or a publish of one hour (minutes).
STALE_RUN_THRESHOLD: Final = timedelta(hours=2)

_REAP: Final = "reap stale runs"

_log = structlog.get_logger(__name__)


class HourlyRunError(RuntimeError):
    """One or more steps failed. The message holds step names only."""

    def __init__(self, failed: list[str]) -> None:
        self.failed = tuple(failed)
        self.detail = "failed steps: " + ", ".join(failed)
        super().__init__(self.detail)


@dataclass(frozen=True)
class _Step:
    """`prepare` reads what the step needs from settings and returns the call, given a run id.

    Apart, so that a missing setting, which fails before the step can record itself, still
    leaves a row.
    """

    command: str
    source: str
    prepare: Callable[[], Callable[[str], None]]
    error_fields: Callable[[BaseException], dict[str, object]]


def _steps(root: str, settings: Settings, parent: str) -> tuple[_Step, ...]:
    def ingest_eia() -> Callable[[str], None]:
        key = settings.require_eia_api_key()
        return lambda run_id: eia.run_ingest(
            root, settings, key, run_id=run_id, requested=None, parent_run_id=parent
        )

    def ingest_entsoe() -> Callable[[str], None]:
        token = settings.require_entsoe_api_token()
        return lambda run_id: entsoe.run_ingest(
            root, settings, token, run_id=run_id, requested=None, parent_run_id=parent
        )

    def ingest_openmeteo() -> Callable[[str], None]:
        return lambda run_id: openmeteo.run_ingest(
            root, settings, run_id=run_id, requested=None, parent_run_id=parent
        )

    def publish_gold() -> Callable[[str], None]:
        return lambda run_id: gold.publish_gold(
            root, settings, run_id=run_id, requested=None, parent_run_id=parent
        )

    return (
        _Step(eia.COMMAND, "eia", ingest_eia, eia.error_fields),
        _Step(entsoe.COMMAND, "entsoe", ingest_entsoe, entsoe.error_fields),
        _Step(openmeteo.COMMAND, "openmeteo", ingest_openmeteo, openmeteo.error_fields),
        _Step(gold.COMMAND, gold.SOURCE, publish_gold, gold.error_fields),
    )


def run_hourly(
    root: str,
    settings: Settings,
    *,
    run_id: str,
    lock: RunLock,
    now: Callable[[], datetime] = pipeline.utc_now,
) -> None:
    """Run every step once. Raises `HourlyRunError` if any failed.

    `KeyboardInterrupt` stops the run at once. If the lock is lost, no further step starts.

    Ends by alerting (`gridcarbon.alerts`), also when steps failed; a run stopped by an
    interrupt or a lost lock does not. An alert that fails changes nothing here.
    """
    failed: list[str] = []
    outcomes: list[alerts.StepOutcome] = []
    run = PipelineRun(
        run_id=run_id,
        source=SOURCE,
        command=COMMAND,
        mode=Mode.REGULAR,
        status=RunStatus.RUNNING,
        started_at=now(),
    )
    with run_context(run_id=run_id, source=SOURCE):
        try:
            abandoned = reap_stale_runs(
                root, settings, now=now(), older_than=STALE_RUN_THRESHOLD, current_run_id=run_id
            )
            if abandoned:
                _log.warning("stale runs abandoned", run_ids=abandoned)
            outcomes.append(alerts.StepOutcome(_REAP, SOURCE, run_id, failed=False))
        except Exception as error:  # housekeeping: the ingestion still runs
            failed.append(_REAP)
            outcomes.append(alerts.StepOutcome(_REAP, SOURCE, run_id, failed=True))
            _log.error("could not reap stale runs", error_type=type(error).__name__)

        record_run(root, settings, run)
        try:
            for step in _steps(root, settings, run_id):
                if lock.lost:
                    failed.append(f"{step.command} (not run, lock lost)")
                    continue
                step_run_id = uuid4().hex
                ok = _run_step(root, settings, step, step_run_id, run_id, now)
                outcomes.append(
                    alerts.StepOutcome(step.command, step.source, step_run_id, failed=not ok)
                )
                if not ok:
                    failed.append(step.command)
            lock.ensure_held()
        except BaseException as error:
            pipeline.record_failure(
                root, settings, run, RunError.from_exception(error), now(), record_run, _log
            )
            _log.error("hourly run failed", error_type=type(error).__name__)
            raise

        if failed:
            failure = HourlyRunError(failed)
            record_run(
                root,
                settings,
                replace(
                    run,
                    status=RunStatus.FAILED,
                    finished_at=now(),
                    error=RunError.from_exception(failure, detail=failure.detail),
                ),
            )
            alerts.after_hourly(root, settings, run_id=run_id, steps=outcomes, now=now)
            _log.error("hourly run failed", error=failure.detail)
            raise failure

        record_run(root, settings, replace(run, status=RunStatus.SUCCEEDED, finished_at=now()))
        alerts.after_hourly(root, settings, run_id=run_id, steps=outcomes, now=now)
        _log.info("hourly run succeeded")


def _run_step(
    root: str,
    settings: Settings,
    step: _Step,
    run_id: str,
    parent: str,
    now: Callable[[], datetime],
) -> bool:
    """Run one step, keeping its failure here. `True` if it succeeded."""
    with structlog.contextvars.bound_contextvars(
        run_id=run_id, source=step.source, parent_run_id=parent
    ):
        started_at = now()
        try:
            try:
                call = step.prepare()
            except Exception as error:
                run = PipelineRun(
                    run_id=run_id,
                    source=step.source,
                    command=step.command,
                    mode=Mode.REGULAR,
                    status=RunStatus.RUNNING,
                    started_at=started_at,
                    parent_run_id=parent,
                )
                pipeline.record_failure(
                    root, settings, run, RunError.from_exception(error), now(), record_run, _log
                )
                raise
            call(run_id)
        except (KeyboardInterrupt, SystemExit):
            raise
        except BaseException as error:  # a pyo3 `PanicException` is not an `Exception`
            _log.error("step failed", step=step.command, **step.error_fields(error))
            return False
    return True
