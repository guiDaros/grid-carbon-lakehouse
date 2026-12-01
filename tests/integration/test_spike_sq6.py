"""SQ-6: do tables from `create_table` keep a protocol that DuckDB can read?

DuckDB reads local tables only here; `delta_scan` on Azurite is SQ-2. `INSTALL delta`
downloads the extension from extensions.duckdb.org the first time it runs on a machine.
"""

from collections.abc import Iterator
from pathlib import Path

import duckdb
import pytest
from deltalake import DeltaTable, Field, Schema
from deltalake.schema import ArrayType, PrimitiveType, StructType

from gridcarbon.config import Settings
from gridcarbon.storage import (
    MIN_READER_VERSION,
    MIN_WRITER_VERSION,
    Layer,
    Source,
    create_table,
    delta_storage_options,
    duckdb_location,
    duckdb_setup_statements,
    table_uri,
)

from .spike_support import (
    CHANGES,
    INITIAL,
    MERGED,
    SCHEMA,
    Row,
    create_with_rows,
    merge,
    open_table,
    row_from_micros,
)

pytestmark = pytest.mark.integration


def assert_pinned_protocol(table: DeltaTable) -> None:
    protocol = table.protocol()
    assert protocol.min_reader_version == MIN_READER_VERSION
    assert protocol.min_writer_version == MIN_WRITER_VERSION
    assert protocol.reader_features is None
    assert protocol.writer_features is None


def test_created_table_has_the_pinned_protocol(spike_table: str, settings: Settings) -> None:
    created = create_table(spike_table, SCHEMA, settings)

    assert_pinned_protocol(created)
    assert_pinned_protocol(open_table(spike_table, settings))
    assert created.metadata().configuration == {
        "delta.minReaderVersion": "1",
        "delta.minWriterVersion": "2",
    }


def test_append_and_merge_keep_the_protocol(spike_table: str, settings: Settings) -> None:
    create_with_rows(spike_table, settings, INITIAL)
    merge(spike_table, settings, CHANGES)

    assert_pinned_protocol(open_table(spike_table, settings))


@pytest.mark.parametrize(
    "column_type",
    [
        PrimitiveType("timestamp_ntz"),
        StructType([Field("at", PrimitiveType("timestamp_ntz"))]),
        ArrayType(PrimitiveType("timestamp_ntz")),
    ],
    ids=["column", "struct field", "array item"],
)
def test_schema_needing_a_table_feature_is_rejected_before_writing(
    spike_table: str, settings: Settings, column_type: PrimitiveType | StructType | ArrayType
) -> None:
    schema = Schema([Field("observed", column_type)])

    with pytest.raises(ValueError, match="timestampNtz"):
        create_table(spike_table, schema, settings)

    options = delta_storage_options(spike_table, settings).get_secret_value()
    assert not DeltaTable.is_deltatable(spike_table, storage_options=options)


def test_delta_rs_alone_upgrades_the_protocol_despite_the_pinned_versions(tmp_path: Path) -> None:
    """Why `create_table` checks the schema: the configuration alone does not hold."""
    table = DeltaTable.create(
        tmp_path.as_uri(),
        Schema([Field("observed", PrimitiveType("timestamp_ntz"))]),
        configuration={"delta.minReaderVersion": "1", "delta.minWriterVersion": "2"},
    )

    protocol = table.protocol()
    assert (protocol.min_reader_version, protocol.min_writer_version) == (3, 7)
    assert protocol.writer_features == ["timestampNtz"]


@pytest.fixture(params=["lake", "lake with space"])
def local_table(
    request: pytest.FixtureRequest, tmp_path: Path, settings: Settings
) -> Iterator[tuple[str, duckdb.DuckDBPyConnection]]:
    """A merged local table, and a DuckDB connection set up by the production statements."""
    root = str(tmp_path / request.param)
    uri = table_uri(root, Layer.SILVER, Source.EIA, "spike_duckdb")
    create_with_rows(uri, settings, INITIAL)
    merge(uri, settings, CHANGES)

    with duckdb.connect() as connection:
        for statement in duckdb_setup_statements(root, settings).get_secret_value():
            connection.execute(statement)
        yield uri, connection


def scan(connection: duckdb.DuckDBPyConnection, location: str) -> list[Row]:
    # epoch_us: fetching TIMESTAMPTZ as `datetime` needs `tzdata` on Windows.
    result = connection.execute(
        "SELECT region, epoch_us(ts), demand_mw FROM delta_scan(?) ORDER BY region, ts",
        [location],
    ).fetchall()
    return [row_from_micros(*values) for values in result]


def test_duckdb_reads_the_table(local_table: tuple[str, duckdb.DuckDBPyConnection]) -> None:
    uri, connection = local_table
    location = duckdb_location(uri)

    assert scan(connection, location) == MERGED
    columns = connection.execute("DESCRIBE SELECT * FROM delta_scan(?)", [location]).fetchall()
    assert [(name, kind) for name, kind, *_ in columns] == [
        ("region", "VARCHAR"),
        ("ts", "TIMESTAMP WITH TIME ZONE"),
        ("demand_mw", "DOUBLE"),
    ]
