"""The gold schemas against the dbt contracts, and `conform` (specs/005, T7).

FR-11; AC-14.
"""

from datetime import UTC, datetime
from pathlib import Path

import pytest
from arro3.core import Array, DataType, Field, Schema, Table

from gridcarbon.arrow import strings, timestamps
from gridcarbon.coverage import Mode
from gridcarbon.gold.build import DbtResult, NodeResult
from gridcarbon.gold.publish import DbtBuildError, GoldSchemaError, _merge_fact, conform
from gridcarbon.gold.schemas import (
    FCT_GENERATION_HOURLY,
    GOLD_TABLES,
    PUBLISH_COLUMNS,
    GoldTable,
)
from gridcarbon.ops import PipelineRun, RunStatus

DBT = Path(__file__).resolve().parents[2] / "dbt" / "models" / "gold"
YML_TYPES = {
    "string": "varchar",
    "double": "double",
    "long": "bigint",
    "boolean": "boolean",
    "timestamp": "timestamp with time zone",
}


def contract(model: str) -> list[tuple[str, str, bool]]:
    """`(column, data_type, not null)` from `gold.yml`, read line by line (no YAML dependency)."""
    lines = (DBT / "gold.yml").read_text(encoding="utf-8").splitlines()
    start = lines.index(f"  - name: {model}")
    columns: list[tuple[str, str, bool]] = []
    for number in range(start + 1, len(lines)):
        line = lines[number]
        if line.startswith("  - name: "):
            break
        if line.startswith("      - name: "):
            name = line.removeprefix("      - name: ")
            data_type = lines[number + 1].strip().removeprefix("data_type: ")
            columns.append((name, data_type, "not_null" in lines[number + 2]))
    return columns


@pytest.mark.parametrize("table", GOLD_TABLES, ids=lambda table: table.name)
def test_the_delta_schema_is_the_contract_of_the_model(table: GoldTable) -> None:
    expected = [
        (field.name, YML_TYPES[field.type.type], not field.nullable)
        for field in table.schema.fields
        if field.name not in PUBLISH_COLUMNS
    ]
    assert contract(table.name) == expected


def exported(
    zone: list[str | None] | None = None,
    names: tuple[str, ...] = ("zone", "hour_utc", "energy_source", "generation_mwh"),
    time_zone: str = "UTC",
) -> Table:
    """What DuckDB exports for `fct_generation_hourly`: every column nullable."""
    columns: dict[str, Array] = {
        "zone": strings(["ES"] if zone is None else zone),
        "hour_utc": timestamps([datetime(2026, 1, 1, tzinfo=UTC)]).cast(
            DataType.timestamp("us", tz=time_zone)
        ),
        "energy_source": strings(["gas"]),
        "generation_mwh": Array([None], DataType.float64()),
    }
    fields = [Field(name, columns[name].type, nullable=True) for name in names]
    return Table.from_arrays([columns[name] for name in names], schema=Schema(fields))


def test_a_result_takes_the_schema_of_the_table() -> None:
    result = conform(FCT_GENERATION_HOURLY, exported())

    arrow = FCT_GENERATION_HOURLY.schema.to_arrow()
    assert result.num_rows == 1
    assert result.schema == Schema([arrow.field(index) for index in range(4)])


@pytest.mark.parametrize(
    ("data", "message"),
    [
        (exported(names=("zone", "hour_utc", "energy_source")), "has columns"),
        (exported(names=("hour_utc", "zone", "energy_source", "generation_mwh")), "has columns"),
        (exported(time_zone="America/Sao_Paulo"), "another type in hour_utc"),
        (exported(zone=[None]), "nulls in zone"),
    ],
    ids=["missing column", "order", "time zone label", "null in a NOT NULL column"],
)
def test_any_difference_is_refused(data: Table, message: str) -> None:
    with pytest.raises(GoldSchemaError, match=message):
        conform(FCT_GENERATION_HOURLY, data)


def test_a_build_error_repeats_node_names_and_unmapped_codes_only() -> None:
    message = "Runtime Error in test x\n  Invalid Input Error: unmapped entsoe code: B99\nselect 1"
    result = DbtResult(False, (NodeResult("test.gridcarbon.x", "error", message),))

    error = DbtBuildError(result)

    assert str(error) == (
        "dbt build failed; unmapped entsoe code: B99; failed nodes: test.gridcarbon.x"
    )
    assert str(DbtBuildError(DbtResult(False, (), "IOException: secret text"))) == (
        "dbt build failed; dbt could not run: IOException"
    )


@pytest.mark.parametrize("batches", [0, 1, 3], ids=["empty", "one chunk", "several chunks"])
def test_a_fact_gets_its_run_columns_whatever_the_chunking(batches: int) -> None:
    """DuckDB returns an empty result without a chunk and a large one in several."""
    one = conform(FCT_GENERATION_HOURLY, exported())
    data = Table.from_batches(one.to_batches() * batches, schema=one.schema)
    run = PipelineRun(
        run_id="r",
        source="gold",
        command="publish gold",
        mode=Mode.REGULAR,
        status=RunStatus.RUNNING,
        started_at=datetime(2026, 1, 2, tzinfo=UTC),
    )

    result = _merge_fact(FCT_GENERATION_HOURLY, data, run)

    assert result.num_rows == batches
    assert result.schema == FCT_GENERATION_HOURLY.schema.to_arrow()
