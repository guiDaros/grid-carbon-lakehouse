"""SQ-2: can DuckDB `delta_scan` read a delta-rs table on Azurite?

`INSTALL delta` and `INSTALL azure` download the extensions from extensions.duckdb.org
the first time they run on a machine.
"""

import secrets

import duckdb
import pytest

from gridcarbon.config import Settings, load_settings
from gridcarbon.storage import (
    Layer,
    Source,
    configure_duckdb,
    delta_storage_options,
    duckdb_location,
    table_uri,
)

from .spike_support import (
    CHANGES,
    INITIAL,
    MERGED,
    Row,
    create_with_rows,
    merge,
    read_rows,
    scan,
)

pytestmark = pytest.mark.integration


@pytest.fixture
def merged_table(azurite_root: str, settings: Settings) -> str:
    """A table in the running Azurite, merged so that some of its files are obsolete."""
    uri = table_uri(azurite_root, Layer.SILVER, Source.EIA, f"duckdb_{secrets.token_hex(8)}")
    create_with_rows(uri, settings, INITIAL)
    merge(uri, settings, CHANGES)
    return uri


def scan_with_production_setup(uri: str, settings: Settings) -> list[Row]:
    with duckdb.connect() as connection:
        configure_duckdb(connection, uri, settings)
        return scan(connection, duckdb_location(uri))


def test_duckdb_reads_the_az_table(merged_table: str, settings: Settings) -> None:
    rows = scan_with_production_setup(merged_table, settings)

    # MERGED, not every Parquet file: a reader ignoring the Delta log returns stale rows.
    assert rows == read_rows(merged_table, settings) == MERGED


def test_duckdb_connects_to_the_configured_endpoint(
    monkeypatch: pytest.MonkeyPatch, merged_table: str, dead_endpoint: str, settings: Settings
) -> None:
    options = delta_storage_options(merged_table, settings).get_secret_value()
    account = options["account_name"]
    monkeypatch.setenv(
        "AZURITE_CONNECTION_STRING",
        f"DefaultEndpointsProtocol=http;AccountName={account};"
        f"AccountKey={options['account_key']};BlobEndpoint=http://{dead_endpoint}/{account};",
    )

    # The table is on the real Azurite, with the right account and key: the scan can only
    # fail because it went to the dead endpoint. Succeeding would mean it was ignored.
    # The message is not checked: it depends on the platform's HTTP client. On Linux it
    # names the dead port; on Windows it carries only a WinHTTP error code (12029) and
    # names no port at all (docs/spikes/001-findings.md, SQ-2).
    with pytest.raises(duckdb.IOException):
        scan_with_production_setup(merged_table, load_settings())
