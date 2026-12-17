"""ENTSO-E bronze, quarantine and silver `MERGE` on local roots and Azurite (specs/003, T6a, T6b).

FR-6, FR-13, NFR-7; AC-15 (writer half), AC-16, AC-17. Runs on the `storage_root` fixture; each
test works under its own prefix, because the Azurite container is shared by the session. Rows come
from the sanitized fixtures; revisions change a value in memory.
"""

import json
import secrets
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from deltalake import DeltaTable

from gridcarbon.config import Settings
from gridcarbon.delta_io import read_rows
from gridcarbon.hashing import value_hash
from gridcarbon.quarantine import merge_quarantine
from gridcarbon.sources.entsoe.config import DATASETS, ZONES, Dataset, Zone
from gridcarbon.sources.entsoe.parser import SilverRow, parse_chunk
from gridcarbon.sources.entsoe.writers import (
    append_bronze,
    bronze_uri,
    merge_silver,
    open_bronze,
    open_quarantine,
    open_silver,
    quarantine_uri,
    silver_keys,
    silver_uri,
)
from gridcarbon.storage import delta_storage_options
from gridcarbon.windows import TimeWindow

pytestmark = pytest.mark.integration

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "entsoe"
BY_NAME = {dataset.name: dataset for dataset in DATASETS}
ZONE_BY_NAME = {zone.name: zone for zone in ZONES}
FIRST_RUN = datetime(2026, 12, 17, 10, 0, 0, 123456, tzinfo=UTC)
SECOND_RUN = FIRST_RUN + timedelta(hours=1)
THIRD_RUN = FIRST_RUN + timedelta(hours=2)
WINDOW = TimeWindow(datetime(2026, 12, 12, tzinfo=UTC), datetime(2026, 12, 16, tzinfo=UTC))
CASES = [
    pytest.param("actual_load", "actual_load_fr", id="actual_load"),
    pytest.param("generation_by_type", "generation_by_type_de_lu", id="generation_by_type"),
    pytest.param("day_ahead_price", "day_ahead_price_de_lu", id="day_ahead_price"),
]


@pytest.fixture
def root(storage_root: str) -> str:
    return f"{storage_root}/{secrets.token_hex(8)}"


def recorded(case: str) -> tuple[Dataset, Zone, bytes]:
    """The dataset, zone and sanitized body of a recorded case."""
    meta = json.loads((FIXTURES / f"{case}.meta.json").read_bytes())
    body = (FIXTURES / f"{case}.xml").read_bytes()
    return BY_NAME[meta["dataset"]], ZONE_BY_NAME[meta["zone"]], body


def open_table(uri: str, settings: Settings) -> DeltaTable:
    return DeltaTable(uri, storage_options=delta_storage_options(uri, settings).get_secret_value())


def silver_rows(case: str) -> list[SilverRow]:
    dataset, zone, body = recorded(case)
    parsed = parse_chunk(dataset, zone, body)
    assert parsed.quarantine == ()
    return list(parsed.silver)


def stored(root: str, name: str, settings: Settings) -> dict[tuple[object, ...], dict[str, object]]:
    dataset = BY_NAME[name]
    keys = silver_keys(dataset)
    rows = read_rows(open_table(silver_uri(root, dataset), settings))
    return {tuple(row[key] for key in keys): row for row in rows}


def key_of(row: SilverRow, name: str) -> tuple[object, ...]:
    return tuple(getattr(row, key) for key in silver_keys(BY_NAME[name]))


def version(root: str, name: str, settings: Settings) -> int:
    return open_table(silver_uri(root, BY_NAME[name]), settings).version()


@pytest.mark.parametrize(("name", "case"), CASES)
def test_insert_rerun_and_revision(root: str, settings: Settings, name: str, case: str) -> None:
    """AC-15, AC-16: same window twice changes nothing; a revision changes one row."""
    dataset = BY_NAME[name]
    rows = silver_rows(case)
    first = merge_silver(open_silver(root, dataset, settings), dataset, rows, "run-1", FIRST_RUN)
    after_first = stored(root, name, settings)
    commits = version(root, name, settings)

    rerun = merge_silver(open_silver(root, dataset, settings), dataset, rows, "run-2", SECOND_RUN)

    assert (first.inserted, first.updated) == (len(rows), 0)
    assert (rerun.inserted, rerun.updated) == (0, 0)
    assert stored(root, name, settings) == after_first
    assert version(root, name, settings) == commits == 1

    target = rows[7]
    revised = [replace(target, value=123456.5, value_hash=value_hash(123456.5, target.units))]
    update = merge_silver(
        open_silver(root, dataset, settings), dataset, revised, "run-3", THIRD_RUN
    )

    assert (update.inserted, update.updated) == (0, 1)
    after = stored(root, name, settings)
    changed = key_of(target, name)
    assert {k: v for k, v in after.items() if k != changed} == {
        k: v for k, v in after_first.items() if k != changed
    }
    row = after[changed]
    assert (row["value"], row["revision_count"], row["last_run_id"]) == (123456.5, 1, "run-3")
    assert (row["first_seen_at"], row["last_updated_at"]) == (FIRST_RUN, THIRD_RUN)
    assert version(root, name, settings) == commits + 1


def test_a_negative_price_and_both_sequences_survive_the_merge(
    root: str, settings: Settings
) -> None:
    """AC-17, D-33: a negative value is stored as is; two sequences of an interval are two rows."""
    dataset = BY_NAME["day_ahead_price"]
    rows = silver_rows("day_ahead_price_de_lu")
    negative = replace(rows[0], value=-12.5, value_hash=value_hash(-12.5, rows[0].units))

    merge_silver(
        open_silver(root, dataset, settings), dataset, [negative, *rows[1:]], "run-1", FIRST_RUN
    )

    table = stored(root, "day_ahead_price", settings)
    assert table[key_of(negative, "day_ahead_price")]["value"] == -12.5
    assert len(table) == len(rows) == 384
    assert {key[1] for key in table} == {"1", "2"}


def test_bronze_appends_again_and_quarantine_is_insert_only(root: str, settings: Settings) -> None:
    """FR-6: a rerun adds a bronze row and no quarantine row or commit."""
    dataset, zone, body = recorded("actual_load_fr")
    invalid = body.replace(b"<quantity>", b"<quantity>x", 1)
    bad = parse_chunk(dataset, zone, invalid).quarantine
    assert len(bad) == 1

    def one_run(run_id: str) -> None:
        append_bronze(
            open_bronze(root, dataset, settings),
            run_id,
            dataset,
            zone,
            WINDOW,
            invalid,
            None,
            WINDOW,
            FIRST_RUN,
        )
        merge_quarantine(open_quarantine(root, dataset, settings), bad, run_id, FIRST_RUN)

    one_run("run-1")
    quarantine = open_table(quarantine_uri(root, dataset), settings)
    commits = quarantine.version()
    one_run("run-2")

    bronze = read_rows(open_table(bronze_uri(root, dataset), settings))
    assert [r["run_id"] for r in sorted(bronze, key=lambda r: str(r["run_id"]))] == [
        "run-1",
        "run-2",
    ]
    assert len(read_rows(open_table(quarantine_uri(root, dataset), settings))) == 1
    assert open_table(quarantine_uri(root, dataset), settings).version() == commits
