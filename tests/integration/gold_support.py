"""Shared by the gold build tests (specs/005): settings for the dbt project and database reads."""

from datetime import datetime
from pathlib import Path
from typing import Final

import duckdb
import pytest

from gridcarbon.config import Settings, load_settings

DBT_PROJECT: Final = Path(__file__).resolve().parents[2] / "dbt"


def gold_settings(monkeypatch: pytest.MonkeyPatch) -> Settings:
    """Settings that find the repository's dbt project from any working directory."""
    monkeypatch.setenv("GRIDCARBON_DBT_PROJECT_DIR", str(DBT_PROJECT))
    return load_settings()


def query(database: Path, sql: str) -> list[tuple[object, ...]]:
    """Rows of `sql` on a built database.

    Select timestamps with `hour(...)`: fetching a TIMESTAMPTZ needs `tzdata` on Windows.
    """
    with duckdb.connect(str(database), read_only=True, config={"TimeZone": "UTC"}) as connection:
        return connection.execute(sql).fetchall()


def hour(moment: datetime) -> str:
    """How `strftime(hour_utc, '%Y-%m-%dT%H')` writes the hour of `moment`."""
    return moment.strftime("%Y-%m-%dT%H")


def zone_hours(database: Path, *columns: str) -> dict[tuple[str, str], tuple[object, ...]]:
    """`(zone, hour)` -> the named columns of `fct_zone_hourly`."""
    sql = (
        "select zone, strftime(hour_utc, '%Y-%m-%dT%H'), "  # noqa: S608 - column names of the test
        f"{', '.join(columns)} from fct_zone_hourly"
    )
    return {(str(row[0]), str(row[1])): row[2:] for row in query(database, sql)}
