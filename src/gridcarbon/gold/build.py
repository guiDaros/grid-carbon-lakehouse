"""Run the dbt project over the silver tables of one lake (spec 005, FR-15, D-10, D-20).

dbt reads silver with `delta_scan`; this module builds the table locations with `table_uri`
and passes them as vars, so the dbt project holds no path (ADR-0011). Nothing here writes
Delta (ADR-0009): the result is a DuckDB database.
"""

import json
import os
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Final

from dbt.adapters.duckdb.connections import DuckDBConnectionManager
from dbt.cli.main import dbtRunner, dbtRunnerResult
from deltalake import DeltaTable

from gridcarbon.arrow import aware_utc
from gridcarbon.config import Settings
from gridcarbon.storage import Layer, Source, delta_storage_options, duckdb_location, table_uri

REQUIRED_SILVER: Final[tuple[tuple[Source, str], ...]] = (
    (Source.EIA, "region_hourly"),
    (Source.EIA, "fuel_type_hourly"),
    (Source.ENTSOE, "actual_load"),
    (Source.ENTSOE, "generation_by_type"),
    (Source.ENTSOE, "day_ahead_price"),
    (Source.OPENMETEO, "weather_hourly"),
)
# Read by a staging view that no gold model uses; disabled when the table is not there.
OPTIONAL_SILVER: Final[tuple[tuple[Source, str], ...]] = ((Source.EIA, "interchange_hourly"),)

_DATABASE_VARIABLE: Final = "GRIDCARBON_DBT_DATABASE"


class MissingSilverTableError(RuntimeError):
    """A required silver table does not exist (FR-15)."""


@dataclass(frozen=True)
class NodeResult:
    """One seed, model or test of a dbt run."""

    unique_id: str
    status: str
    message: str | None


@dataclass(frozen=True)
class DbtResult:
    """What a dbt command did. `error` is set when dbt could not run its nodes at all."""

    success: bool
    nodes: tuple[NodeResult, ...]
    error: str | None = None

    def failures(self) -> tuple[NodeResult, ...]:
        return tuple(node for node in self.nodes if node.status in ("error", "fail"))


def silver_vars(root: str, settings: Settings) -> dict[str, str]:
    """`silver_<source>_<dataset>` -> what `delta_scan` reads, for every table that exists.

    Raises `MissingSilverTableError` naming every required table that does not.
    """
    locations: dict[str, str] = {}
    missing: list[str] = []
    for source, dataset in (*REQUIRED_SILVER, *OPTIONAL_SILVER):
        uri = table_uri(root, Layer.SILVER, source, dataset)
        options = delta_storage_options(uri, settings).get_secret_value()
        if DeltaTable.is_deltatable(uri, storage_options=options):
            locations[f"silver_{source.value}_{dataset}"] = duckdb_location(uri)
        elif (source, dataset) in REQUIRED_SILVER:
            missing.append(f"{source.value}/{dataset}")
    if missing:
        raise MissingSilverTableError(f"missing silver tables: {', '.join(missing)}")
    return locations


def run_dbt(
    command: str,
    root: str,
    settings: Settings,
    database: Path,
    *,
    now: datetime,
) -> DbtResult:
    """Run `dbt <command>` on the lake at `root`, into the DuckDB file `database`.

    `now` is the build time: weather of hours not ended by then is left out (D-23). dbt's
    target and log files go next to `database`; its console output is off (NFR-4). The
    Azurite connection string, if `root` needs one, is read from the environment by the
    plugin. The database is closed when this returns.
    """
    variables = {
        "storage_root": root,
        "built_at": aware_utc("now", now).isoformat(),
        **silver_vars(root, settings),
    }
    project = str(Path(settings.dbt_project_dir).resolve())
    work = database.resolve().parent
    arguments = [
        command,
        *("--project-dir", project),
        *("--profiles-dir", project),
        *("--target", "azurite" if root.startswith("az://") else "local"),
        *("--target-path", str(work / "target")),
        *("--log-path", str(work / "logs")),
        *("--log-level", "none"),
        *("--log-level-file", "debug"),
        "--no-send-anonymous-usage-stats",
        "--no-partial-parse",
        *("--vars", json.dumps(variables)),
    ]
    with _database_variable(database.resolve()):
        try:
            result = dbtRunner().invoke(arguments)
            # dbt returns an interrupt instead of raising it.
            if isinstance(result.exception, KeyboardInterrupt):
                raise KeyboardInterrupt
            return _summarise(result)
        finally:
            # dbt-duckdb keeps the database open after `invoke` returns; on Windows the file
            # then cannot be read (spike 005, F-6).
            DuckDBConnectionManager.close_all_connections()  # type: ignore[no-untyped-call]


@contextmanager
def _database_variable(database: Path) -> Iterator[None]:
    """`dbt/profiles.yml` takes the database path from the environment."""
    previous = os.environ.get(_DATABASE_VARIABLE)
    os.environ[_DATABASE_VARIABLE] = database.as_posix()
    try:
        yield
    finally:
        if previous is None:
            del os.environ[_DATABASE_VARIABLE]
        else:
            os.environ[_DATABASE_VARIABLE] = previous


def _summarise(result: dbtRunnerResult) -> DbtResult:
    # `result.result` is a different type per dbt command; only run results have `results`.
    nodes = tuple(
        NodeResult(node.node.unique_id, str(node.status), node.message)
        for node in getattr(result.result, "results", ())
    )
    error = result.exception
    return DbtResult(
        success=bool(result.success),
        nodes=nodes,
        error=None if error is None else f"{type(error).__name__}: {error}",
    )
