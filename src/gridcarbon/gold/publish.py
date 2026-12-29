"""`publish gold`: build gold with dbt and write it with delta-rs (specs/005, FR-10 to FR-15).

The order is the guarantee (design.md, "Publish flow"): silver tables checked, `dbt build` into
a new temporary database, every model conformed to its Delta schema, every existing gold table
checked, and only then the first write. Delta has no transaction over several tables, so a
failure during the writes can leave some tables newer than others; a rerun converges.
"""

import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Final

import duckdb
import structlog
from arro3.core import Schema, Table

from gridcarbon import run as pipeline
from gridcarbon.arrow import strings, timestamps
from gridcarbon.config import ConfigError, Settings
from gridcarbon.coverage import Mode, PlanError, Stream, require_aligned
from gridcarbon.delta_io import (
    Delete,
    DeltaIOError,
    MergeCounts,
    Update,
    any_distinct,
    check_if_present,
    create_if_missing,
    merge,
    replace_if_changed,
)
from gridcarbon.gold.build import DbtResult, MissingSilverTableError, run_dbt, silver_vars
from gridcarbon.gold.schemas import (
    GOLD_TABLES,
    HOUR_COLUMN,
    PUBLISH_COLUMNS,
    GoldTable,
)
from gridcarbon.logging import run_context
from gridcarbon.ops import PipelineRun, RunError, RunStatus, StreamCounts, record_run
from gridcarbon.storage import Layer, table_uri
from gridcarbon.windows import TimeWindow, WindowError

SOURCE: Final = "gold"
COMMAND: Final = "publish gold"

_log = structlog.get_logger(__name__)

_EPOCH: Final = datetime(1970, 1, 1, tzinfo=UTC)
_MICROSECOND: Final = timedelta(microseconds=1)
# What `dbt/tests/generic/known_code.sql` raises. Only codes of this shape are ever repeated.
_UNMAPPED_CODE: Final = re.compile(r"unmapped (?:eia|entsoe) code: [A-Za-z0-9_, -]{1,200}")


class GoldSchemaError(RuntimeError):
    """A model's result does not fit its gold table. Names columns and types, never values."""


class DbtBuildError(RuntimeError):
    """`dbt build` did not succeed.

    `detail` holds node names, which come from the dbt project. The message adds the unmapped
    codes (AC-2). Nothing else of what dbt says is kept: it can quote SQL and data.
    """

    def __init__(self, result: DbtResult) -> None:
        failed = sorted(node.unique_id for node in result.failures())
        if failed:
            self.detail = "failed nodes: " + ", ".join(failed)
        elif result.error:
            self.detail = "dbt could not run: " + result.error.partition(":")[0]
        else:
            self.detail = "dbt did not succeed"
        unmapped = sorted(
            {
                match.group(0).strip()
                for node in result.failures()
                for match in _UNMAPPED_CODE.finditer(node.message or "")
            }
        )
        super().__init__("; ".join(["dbt build failed", *unmapped, self.detail]))


_SAFE_MESSAGE_ERRORS: Final = (
    ConfigError,
    WindowError,
    PlanError,
    MissingSilverTableError,
    DbtBuildError,
    GoldSchemaError,
    DeltaIOError,
)


def error_fields(error: BaseException) -> dict[str, object]:
    """The only fields of an error that may be logged: its class and, if safe, its message."""
    return pipeline.error_fields(error, _SAFE_MESSAGE_ERRORS)


@dataclass(frozen=True)
class _Build:
    """What is taken out of the dbt database before it is deleted."""

    tables: Mapping[str, Table]
    null_hours: Mapping[str, int]
    span: TimeWindow | None


def publish_gold(
    root: str,
    settings: Settings,
    *,
    run_id: str,
    requested: TimeWindow | None,
    now: Callable[[], datetime] = pipeline.utc_now,
    parent_run_id: str | None = None,
) -> None:
    """Build gold from all of silver and publish it: every hour, or those of `requested`.

    Returns when the four tables are written and the run is recorded as `succeeded`. Otherwise
    records the run as `failed` (best effort), logs and re-raises; report it with `error_fields`
    only. `now` is the build time, which decides which weather hours have ended (D-23) and stamps
    `last_updated_at`; it is read again only for `finished_at`.
    """
    started_at = now()
    run = PipelineRun(
        run_id=run_id,
        source=SOURCE,
        command=COMMAND,
        mode=Mode.REGULAR if requested is None else Mode.BACKFILL,
        status=RunStatus.RUNNING,
        started_at=started_at,
        requested=requested,
        effective=requested,
        parent_run_id=parent_run_id,
    )
    counts: dict[Stream, StreamCounts] = {}
    with run_context(
        run_id=run_id,
        source=SOURCE,
        window_start=requested.start if requested else None,
        window_end=requested.end if requested else None,
    ):
        try:
            if requested is not None:
                require_aligned(requested)
            silver_vars(root, settings)  # FR-15: before anything is built or recorded as running
            record_run(root, settings, run)
            _log.info("gold build started", mode=run.mode.value)
            build = _build(root, settings, requested, started_at)
            run = replace(run, effective=requested or build.span)
            _write(root, settings, run, build, counts)
        except SystemExit:
            raise
        except BaseException as error:
            detail = error.detail if isinstance(error, DbtBuildError) else None
            pipeline.record_failure(
                root,
                settings,
                replace(run, route_counts=counts),
                RunError.from_exception(error, detail=detail),
                now(),
                record_run,
                _log,
            )
            _log.error("gold publish failed", **error_fields(error))
            raise

        record_run(
            root,
            settings,
            replace(run, status=RunStatus.SUCCEEDED, finished_at=now(), route_counts=counts),
        )
        _log.info("gold publish succeeded", mode=run.mode.value)


def conform(table: GoldTable, data: Table) -> Table:
    """`data`, the result of a model, with the Delta schema of `table` (FR-11).

    DuckDB exports every column as nullable (spike 005, F-5), so names, order and types are
    compared, NOT NULL columns are checked for nulls, and the schema is then taken from the
    table. The `PUBLISH_COLUMNS` of a fact are not part of the comparison, nor of the result.
    """
    arrow = table.schema.to_arrow()
    fields = [arrow.field(index) for index in range(len(arrow))]
    expected = [field for field in fields if field.name not in PUBLISH_COLUMNS]
    names = [data.schema.field(index).name for index in range(len(data.schema))]
    if names != [field.name for field in expected]:
        raise GoldSchemaError(
            f"model {table.name} has columns {', '.join(names)}, expected "
            f"{', '.join(field.name for field in expected)}"
        )
    wrong = [
        field.name
        for index, field in enumerate(expected)
        if data.schema.field(index).type != field.type
    ]
    if wrong:
        raise GoldSchemaError(f"model {table.name} has another type in {', '.join(wrong)}")
    nulls = [
        field.name
        for field in expected
        if not field.nullable and data.column(field.name).null_count
    ]
    if nulls:
        raise GoldSchemaError(f"model {table.name} has nulls in {', '.join(nulls)}")
    return Table.from_arrays(
        [data.column(field.name) for field in expected],
        schema=Schema(expected),
    )


def _build(root: str, settings: Settings, window: TimeWindow | None, built_at: datetime) -> _Build:
    """`dbt build` into a new database, which is read and then deleted (D-20)."""
    with TemporaryDirectory(prefix="gridcarbon-gold-", ignore_cleanup_errors=True) as work:
        database = Path(work) / "gold.duckdb"
        result = run_dbt("build", root, settings, database, now=built_at)
        if not result.success:
            raise DbtBuildError(result)
        return _read(database, window)


def _read(database: Path, window: TimeWindow | None) -> _Build:
    # `TimeZone`: DuckDB labels exported timestamps with the session zone (spike 005, F-5).
    with duckdb.connect(
        str(database), read_only=True, config={"TimeZone": "UTC", "threads": 1}
    ) as connection:
        in_window = "true"
        if window is not None:
            start, end = ((bound - _EPOCH) // _MICROSECOND for bound in (window.start, window.end))
            in_window = f"epoch_us({HOUR_COLUMN}) >= {start} and epoch_us({HOUR_COLUMN}) < {end}"
        tables: dict[str, Table] = {}
        for table in GOLD_TABLES:
            where = in_window if table.is_fact else "true"
            order = ", ".join(table.keys)
            sql = f"select * from {table.name} where {where} order by {order}"  # noqa: S608 - our names
            tables[table.name] = conform(table, Table.from_arrow(connection.sql(sql)))
        # D-18: per zone, a zone without any such hour included.
        null_hours = connection.execute(
            "select zones.zone, count(hours.zone) from dim_zone as zones "  # noqa: S608
            "left join (select zone from int_zone_hours "
            f"where is_incomplete and {in_window}) as hours on zones.zone = hours.zone "
            "group by zones.zone order by zones.zone"
        ).fetchall()
        first, last = connection.execute(
            f"select min(epoch_us({HOUR_COLUMN})), max(epoch_us({HOUR_COLUMN})) "  # noqa: S608
            f"from fct_zone_hourly where {in_window}"
        ).fetchall()[0]
    span = None
    if first is not None:
        span = TimeWindow(
            _EPOCH + first * _MICROSECOND, _EPOCH + last * _MICROSECOND + timedelta(hours=1)
        )
    return _Build(tables, {str(zone): int(count) for zone, count in null_hours}, span)


def _write(
    root: str,
    settings: Settings,
    run: PipelineRun,
    build: _Build,
    counts: dict[Stream, StreamCounts],
) -> None:
    """Check every existing gold table, then write them; `counts` is filled as each is written."""
    uris = {table.name: table_uri(root, Layer.GOLD, None, table.name) for table in GOLD_TABLES}
    for table in GOLD_TABLES:
        check_if_present(uris[table.name], table.schema, settings)
    for table in GOLD_TABLES:
        target = create_if_missing(uris[table.name], table.schema, settings)
        data = build.tables[table.name]
        if table.is_fact:
            merged = _merge_fact(table, data, run)
            result = merge(
                target,
                merged,
                table.keys,
                _update_of(table),
                Delete(HOUR_COLUMN, run.requested),
            )
        else:
            result = replace_if_changed(target, data, table.keys)
        null_hours = build.null_hours if table.name == "fct_zone_hourly" else {}
        counts[Stream(table.name, forecast=False)] = _stream_counts(result, null_hours)
        _log.info(
            "gold table published",
            table=table.name,
            rows=result.source_rows,
            inserted=result.inserted,
            updated=result.updated,
            deleted=result.deleted,
            **({"null_hours": dict(null_hours)} if null_hours else {}),
        )


def _merge_fact(table: GoldTable, data: Table, run: PipelineRun) -> Table:
    """The rows of a fact with the run's `PUBLISH_COLUMNS` added."""
    added = {
        "last_updated_at": timestamps([run.started_at] * data.num_rows),
        "last_run_id": strings([run.run_id] * data.num_rows),
    }
    schema = table.schema.to_arrow()
    if data.num_rows == 0:  # an empty result has no chunk to combine
        return Table.from_batches([], schema=schema)
    fields = [schema.field(index) for index in range(len(schema))]
    # One chunk each: `from_arrays` wants equal chunking, and DuckDB returns a large result in
    # several chunks.
    return Table.from_arrays(
        [
            (
                added[field.name]
                if field.name in added
                else data.column(field.name).combine_chunks()
            ).cast(field.type)
            for field in fields
        ],
        schema=schema,
    )


def _update_of(table: GoldTable) -> Update:
    """Update a matched fact row only when a value changed, its run metadata with it."""
    values = [
        field.name
        for field in table.schema.fields
        if field.name not in (*table.keys, *PUBLISH_COLUMNS)
    ]
    return Update(
        {column: f"source.`{column}`" for column in (*values, *PUBLISH_COLUMNS)},
        when=any_distinct(*values),
    )


def _stream_counts(result: MergeCounts, null_hours: Mapping[str, int]) -> StreamCounts:
    return StreamCounts(
        rows_fetched=result.source_rows,
        inserted=result.inserted,
        updated=result.updated,
        deleted=result.deleted,
        null_hours=null_hours,
    )
