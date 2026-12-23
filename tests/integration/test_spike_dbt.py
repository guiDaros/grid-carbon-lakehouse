"""Spike 005: dbt-duckdb over the silver Delta tables, and back to delta-rs without pyarrow.

Findings: docs/spikes/005-dbt-findings.md. Each test writes its own small lake with delta-rs
and, where dbt is involved, a throwaway dbt project under `tmp_path`.
"""

import importlib.util
import json
import shutil
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pytest
from arro3.core import Array, DataType, Table
from dbt.adapters.duckdb.connections import DuckDBConnectionManager
from dbt.cli.main import dbtRunner
from deltalake import Field, Schema
from deltalake.schema import PrimitiveType

from gridcarbon.arrow import strings, table_from, timestamps
from gridcarbon.config import Settings, load_settings
from gridcarbon.delta_io import (
    SourceSchemaError,
    create_if_missing,
    merge,
    read_rows,
)
from gridcarbon.sources.eia import writers as eia
from gridcarbon.sources.entsoe import writers as entsoe
from gridcarbon.sources.entsoe.config import DATASETS as ENTSOE_DATASETS
from gridcarbon.sources.openmeteo import writers as openmeteo
from gridcarbon.storage import (
    Layer,
    Source,
    configure_duckdb,
    delta_storage_options,
    duckdb_location,
    table_uri,
)

pytestmark = pytest.mark.integration

_HOURS = [datetime(2026, 12, 1, hour, tzinfo=UTC) for hour in (0, 1, 2)]
_SILVER_SCHEMA = Schema(
    [
        Field("zone", PrimitiveType("string"), nullable=False),
        Field("period_start_utc", PrimitiveType("timestamp"), nullable=False),
        Field("value", PrimitiveType("double"), nullable=False),
    ]
)
_GOLD_SCHEMA = Schema(
    [
        Field("zone", PrimitiveType("string"), nullable=False),
        Field("hour_utc", PrimitiveType("timestamp"), nullable=False),
        Field("value", PrimitiveType("double"), nullable=True),
        Field("points", PrimitiveType("long"), nullable=False),
    ]
)
# The casts are part of the finding: without them DuckDB exports HUGEINT as decimal128.
_GOLD_QUERY = """
    select zone, date_trunc('hour', period_start_utc) as hour_utc,
           avg(value)::double as value, count(*)::bigint as points
    from {relation}
    group by all
"""


@pytest.fixture(params=["local", "azurite"])
def root(request: pytest.FixtureRequest, tmp_path: Path) -> str:
    if request.param == "local":
        return (tmp_path / "lake").as_uri()
    base: str = request.getfixturevalue("azurite_root")
    return f"{base}/spike005"


@pytest.fixture
def quiet_dbt(monkeypatch: pytest.MonkeyPatch) -> None:
    """dbt sends usage statistics unless told not to."""
    monkeypatch.setenv("DBT_SEND_ANONYMOUS_USAGE_STATS", "false")
    monkeypatch.setenv("DO_NOT_TRACK", "1")


def _write_silver(root: str, settings: Settings) -> str:
    """Three quarters of hour 0 and one point of hour 1; returns the table URI."""
    uri = table_uri(root, Layer.SILVER, Source.ENTSOE, "spike_values")
    table = create_if_missing(uri, _SILVER_SCHEMA, settings)
    starts = [_HOURS[0], _HOURS[0].replace(minute=15), _HOURS[0].replace(minute=30), _HOURS[1]]
    data = table_from(
        _SILVER_SCHEMA,
        [strings(["FR"] * 4), timestamps(starts), _doubles([1.0, 2.0, 6.0, 5.0])],
    )
    merge(table, data, ("zone", "period_start_utc"))
    return uri


def _doubles(values: list[float]) -> Array:
    return Array(values, DataType.float64())


def _connect(root: str, settings: Settings) -> duckdb.DuckDBPyConnection:
    connection = duckdb.connect()
    connection.execute("set TimeZone = 'UTC'")
    configure_duckdb(connection, root, settings)
    return connection


def _types(data: Table) -> dict[str, str]:
    fields = [data.schema.field(index) for index in range(len(data.schema))]
    return {field.name: str(field.type).strip() for field in fields}


def _write_dbt_project(directory: Path, root: str, database: Path) -> None:
    directory.mkdir()
    (directory / "models").mkdir()
    (directory / "dbt_project.yml").write_text(
        "name: spike\nversion: '1.0'\nprofile: spike\n"
        "flags:\n  send_anonymous_usage_stats: false\n",
        encoding="utf-8",
    )
    profile = {
        "spike": {
            "target": "dev",
            "outputs": {
                "dev": {
                    "type": "duckdb",
                    "path": database.as_posix(),
                    "threads": 1,
                    "settings": {"TimeZone": "UTC"},
                    "module_paths": [Path(__file__).parent.as_posix()],
                    "plugins": [{"module": "spike_dbt_plugin", "config": {"root": root}}],
                }
            },
        }
    }
    # JSON is valid YAML.
    (directory / "profiles.yml").write_text(json.dumps(profile), encoding="utf-8")
    relation = "delta_scan('{{ var(\"spike_values\") }}')"
    (directory / "models" / "gold_hourly.sql").write_text(
        "{{ config(materialized='table') }}\n" + _GOLD_QUERY.format(relation=relation),
        encoding="utf-8",
    )
    (directory / "models" / "schema.yml").write_text(
        "version: 2\n"
        "models:\n"
        "  - name: gold_hourly\n"
        "    config:\n      contract: {enforced: true}\n"
        "    columns:\n"
        "      - {name: zone, data_type: varchar, constraints: [{type: not_null}]}\n"
        "      - {name: hour_utc, data_type: timestamptz, data_tests: [not_null]}\n"
        "      - {name: value, data_type: double}\n"
        "      - {name: points, data_type: bigint}\n",
        encoding="utf-8",
    )


def _dbt_build(project: Path, silver_location: str) -> bool:
    result = dbtRunner().invoke(
        [
            "build",
            "--project-dir",
            str(project),
            "--profiles-dir",
            str(project),
            "--target-path",
            str(project / "target"),
            "--log-path",
            str(project / "logs"),
            "--vars",
            json.dumps({"spike_values": silver_location}),
        ]
    )
    return bool(result.success)


def test_dbt_reads_silver_and_the_result_is_merged_into_gold_without_pyarrow(
    root: str, tmp_path: Path, quiet_dbt: None
) -> None:
    assert importlib.util.find_spec("pyarrow") is None
    settings = load_settings()
    silver = _write_silver(root, settings)
    database = tmp_path / "gold.duckdb"
    project = tmp_path / "dbt"
    _write_dbt_project(project, root, database)

    assert _dbt_build(project, duckdb_location(silver))

    # In the same process as dbt, so this is what `publish gold` would do.
    connection = duckdb.connect(str(database))
    connection.execute("set TimeZone = 'UTC'")
    relation = connection.sql("select * from gold_hourly order by hour_utc")
    result = Table.from_arrow(relation)
    connection.close()
    # dbt-duckdb keeps the database open after `invoke` returns; on Windows the file cannot
    # be read, by this process or another, until the adapter lets go of it.
    DuckDBConnectionManager.close_all_connections()  # type: ignore[no-untyped-call]  # dbt is untyped here

    assert _types(result) == {
        "zone": "arro3.core.DataType<Utf8>",
        "hour_utc": 'arro3.core.DataType<Timestamp(µs, "UTC")>',
        "value": "arro3.core.DataType<Float64>",
        "points": "arro3.core.DataType<Int64>",
    }
    fields = [result.schema.field(index) for index in range(len(result.schema))]
    assert all(field.nullable for field in fields)  # contracts do not survive the export

    gold = create_if_missing(
        table_uri(root, Layer.GOLD, None, "gold_hourly"), _GOLD_SCHEMA, settings
    )
    keys = ("zone", "hour_utc")
    with pytest.raises(SourceSchemaError, match="nullable"):
        merge(gold, result, keys)

    conformed = table_from(
        _GOLD_SCHEMA,
        [result.column(name).combine_chunks() for name in ("zone", "hour_utc", "value", "points")],
    )
    assert merge(gold, conformed, keys).inserted == 2
    version = gold.version()
    assert merge(gold, conformed, keys).inserted == 0
    assert gold.version() == version
    rows = sorted(read_rows(gold), key=lambda row: str(row["hour_utc"]))
    assert [(row["hour_utc"], row["value"], row["points"]) for row in rows] == [
        (_HOURS[0], 3.0, 3),
        (_HOURS[1], 5.0, 1),
    ]

    if root.startswith("az://"):
        key = delta_storage_options(root, settings).get_secret_value()["account_key"].encode()
        written = [database, *(path for path in project.rglob("*") if path.is_file())]
        assert any(path.name == "dbt.log" for path in written)
        assert [path.name for path in written if key in path.read_bytes()] == []


def test_the_timestamp_label_follows_the_session_time_zone(tmp_path: Path) -> None:
    settings = load_settings()
    root = (tmp_path / "lake").as_uri()
    location = duckdb_location(_write_silver(root, settings))
    connection = _connect(root, settings)
    connection.execute("set TimeZone = 'America/Sao_Paulo'")
    result = Table.from_arrow(connection.sql(f"from delta_scan('{location}')"))
    assert _types(result)["period_start_utc"] == (
        'arro3.core.DataType<Timestamp(µs, "America/Sao_Paulo")>'
    )


def test_sum_of_bigint_is_exported_as_decimal128() -> None:
    result = Table.from_arrow(duckdb.connect().sql("select sum(range) as s from range(3)"))
    assert _types(result)["s"] == "arro3.core.DataType<Decimal128(38, 0)>"


def test_a_delta_scan_result_needs_no_pyarrow_and_fetch_helpers_do(tmp_path: Path) -> None:
    settings = load_settings()
    root = (tmp_path / "lake").as_uri()
    location = duckdb_location(_write_silver(root, settings))
    connection = _connect(root, settings)
    assert Table.from_arrow(connection.sql(f"from delta_scan('{location}')")).num_rows == 4
    with pytest.raises(ModuleNotFoundError, match="pyarrow"):
        connection.sql(f"from delta_scan('{location}')").to_arrow_table()


_REAL_SILVER = [
    *(
        (Source.EIA, eia.SILVER_DATASETS[route], eia.silver_schema(route))
        for route in eia.SILVER_DATASETS
    ),
    *((Source.ENTSOE, dataset.name, entsoe.silver_schema(dataset)) for dataset in ENTSOE_DATASETS),
    (Source.OPENMETEO, "weather_hourly", openmeteo.SILVER_SCHEMA),
]


def test_delta_scan_reads_every_real_silver_schema_also_when_empty(root: str) -> None:
    settings = load_settings()
    connection = _connect(root, settings)
    for source, name, schema in _REAL_SILVER:
        uri = table_uri(root, Layer.SILVER, source, name)
        create_if_missing(uri, schema, settings)
        relation = connection.sql(f"from delta_scan('{duckdb_location(uri)}')")
        assert relation.columns == [field.name for field in schema.fields], name
        assert Table.from_arrow(relation).num_rows == 0, name
    assert len(_REAL_SILVER) == 7


# --- extensions ---------------------------------------------------------------------------

_UNREACHABLE = "http://127.0.0.1:9"  # discard port: nothing listens, no traffic leaves


@pytest.fixture
def installed_extensions() -> Iterator[Path]:
    """The extension directory of this machine, with `delta` in it (downloaded if missing)."""
    connection = duckdb.connect()
    connection.execute("install delta")
    row = connection.execute(
        "select install_path from duckdb_extensions() where extension_name = 'delta'"
    ).fetchone()
    assert row is not None
    # <directory>/<version>/<platform>/delta.duckdb_extension
    yield Path(str(row[0])).parents[2]


def _offline(extension_directory: Path) -> duckdb.DuckDBPyConnection:
    connection = duckdb.connect(
        config={"extension_directories": [str(extension_directory)]},
    )
    connection.execute(f"set custom_extension_repository = '{_UNREACHABLE}'")
    connection.execute(f"set autoinstall_extension_repository = '{_UNREACHABLE}'")
    return connection


def test_delta_is_not_bundled_so_an_empty_machine_needs_a_download(tmp_path: Path) -> None:
    connection = _offline(tmp_path / "empty")
    with pytest.raises(duckdb.IOException, match="delta"):
        connection.execute("install delta")
    with pytest.raises(duckdb.Error, match="delta"):
        connection.execute("from delta_scan('nowhere')")


def test_a_pre_installed_extension_loads_with_no_network(
    tmp_path: Path, installed_extensions: Path
) -> None:
    directory = tmp_path / "copied"
    shutil.copytree(installed_extensions, directory)
    settings = load_settings()
    root = (tmp_path / "lake").as_uri()
    location = duckdb_location(_write_silver(root, settings))

    connection = duckdb.connect(config={"extension_directories": [str(directory)]})
    connection.execute(f"set autoinstall_extension_repository = '{_UNREACHABLE}'")
    connection.execute("install delta")  # a no-op: already there, same repository
    connection.execute("load delta")
    row = connection.execute(f"select count(*) from delta_scan('{location}')").fetchone()  # noqa: S608
    assert row == (4,)


def test_install_from_another_repository_than_the_installed_one_is_refused(
    tmp_path: Path, installed_extensions: Path
) -> None:
    directory = tmp_path / "copied"
    shutil.copytree(installed_extensions, directory)
    connection = _offline(directory)
    with pytest.raises(duckdb.InvalidInputException, match="origin is different"):
        connection.execute("install delta")
    connection.execute("load delta")  # LOAD alone does not care
