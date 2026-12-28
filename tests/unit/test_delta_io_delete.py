"""`merge` with `delete`, and `replace_if_changed`, on local tables (specs/005, T7).

FR-12, D-22; AC-15 to AC-17.
"""

from datetime import UTC, datetime
from pathlib import Path

import pytest
from arro3.core import Table
from deltalake import DeltaTable, Field, Schema
from deltalake.schema import PrimitiveType

from gridcarbon.arrow import string_field, strings, table_from, timestamps
from gridcarbon.config import Settings, load_settings
from gridcarbon.delta_io import (
    Delete,
    DeltaIOError,
    MergeKeyError,
    TableMismatchError,
    Update,
    any_distinct,
    check_if_present,
    create_if_missing,
    merge,
    read_rows,
    replace_if_changed,
)
from gridcarbon.windows import TimeWindow

SCHEMA = Schema(
    [
        string_field("zone"),
        Field("hour_utc", PrimitiveType("timestamp"), nullable=False),
        string_field("value", nullable=True),
    ]
)
KEYS = ("zone", "hour_utc")
UPDATE = Update({"value": "source.value"}, when=any_distinct("value"))


def at(number: int) -> datetime:
    return datetime(2026, 1, 1, number, tzinfo=UTC)


def rows(*hours: int, value: str | None = "a") -> Table:
    return table_from(
        SCHEMA,
        [
            strings(["ES"] * len(hours)),
            timestamps([at(h) for h in hours]),
            strings([value] * len(hours)),
        ],
    )


@pytest.fixture
def settings() -> Settings:
    return load_settings()


@pytest.fixture
def table(tmp_path: Path, settings: Settings) -> DeltaTable:
    table = create_if_missing((tmp_path / "t").as_uri(), SCHEMA, settings)
    merge(table, rows(0, 1, 2, 3, 4), KEYS)
    return DeltaTable(table.table_uri)


def stored(table: DeltaTable) -> list[int]:
    return sorted(row["hour_utc"].hour for row in read_rows(DeltaTable(table.table_uri)))  # type: ignore[attr-defined]


def version(table: DeltaTable) -> int:
    return DeltaTable(table.table_uri).version()


def test_only_unmatched_rows_inside_the_window_are_deleted(table: DeltaTable) -> None:
    result = merge(table, rows(2), KEYS, UPDATE, Delete("hour_utc", TimeWindow(at(1), at(4))))

    # 1 and 3 are gone; 0 is before the window and 4 is its exclusive end.
    assert stored(table) == [0, 2, 4]
    assert (result.inserted, result.updated, result.deleted) == (0, 0, 2)


def test_without_a_window_every_unmatched_row_is_deleted(table: DeltaTable) -> None:
    result = merge(table, rows(2), KEYS, UPDATE, Delete("hour_utc"))

    assert stored(table) == [2]
    assert result.deleted == 4


@pytest.mark.parametrize(
    "delete", [Delete("hour_utc"), Delete("hour_utc", TimeWindow(at(1), at(4)))]
)
def test_the_same_input_twice_adds_no_commit(table: DeltaTable, delete: Delete) -> None:
    data = rows(1, 2, 3, value="b")
    merge(table, data, KEYS, UPDATE, delete)
    before = version(table)

    again = merge(DeltaTable(table.table_uri), data, KEYS, UPDATE, delete)

    assert version(table) == before
    assert (again.inserted, again.updated, again.deleted) == (0, 0, 0)


def test_an_empty_source_empties_the_window(table: DeltaTable) -> None:
    result = merge(table, rows(), KEYS, UPDATE, Delete("hour_utc", TimeWindow(at(0), at(3))))

    assert stored(table) == [3, 4]
    assert result.deleted == 3


DIMENSION = Schema([string_field("zone"), string_field("region", nullable=True)])


def zones(*names: str, region: str | None = None) -> Table:
    return table_from(DIMENSION, [strings(list(names)), strings([region] * len(names))])


def test_replace_writes_only_when_the_content_changed(tmp_path: Path, settings: Settings) -> None:
    target = create_if_missing((tmp_path / "d").as_uri(), DIMENSION, settings)
    keys = ("zone",)

    first = replace_if_changed(target, zones("ES", "FR"), keys)
    before = version(target)
    same = replace_if_changed(DeltaTable(target.table_uri), zones("FR", "ES"), keys)  # other order

    assert (first.inserted, same.inserted, same.updated, same.deleted) == (2, 0, 0, 0)
    assert version(target) == before

    new = zones("FR", "DE-LU", region="EU")
    changed = replace_if_changed(DeltaTable(target.table_uri), new, keys)

    assert (changed.inserted, changed.updated, changed.deleted) == (1, 1, 1)
    assert sorted(str(row["zone"]) for row in read_rows(DeltaTable(target.table_uri))) == [
        "DE-LU",
        "FR",
    ]
    assert version(target) == before + 1


def test_replace_refuses_a_repeated_key_and_a_timestamp(table: DeltaTable) -> None:
    before = version(table)

    with pytest.raises(MergeKeyError):
        replace_if_changed(table, rows(1, 1), KEYS)
    with pytest.raises(DeltaIOError, match="timestamp"):
        replace_if_changed(table, rows(1), KEYS)

    assert version(table) == before


def test_check_if_present_creates_nothing_and_refuses_another_schema(
    tmp_path: Path, settings: Settings, table: DeltaTable
) -> None:
    missing = tmp_path / "none"
    check_if_present(missing.as_uri(), SCHEMA, settings)
    assert not missing.exists()

    with pytest.raises(TableMismatchError):
        check_if_present(table.table_uri, Schema([string_field("zone")]), settings)
