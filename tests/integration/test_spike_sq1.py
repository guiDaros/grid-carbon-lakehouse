"""SQ-1: can delta-rs create, append and MERGE a table on `file://` and `az://`?"""

from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import url2pathname

import pytest
from azure.storage.blob import BlobServiceClient
from deltalake import write_deltalake
from deltalake.exceptions import DeltaError

from gridcarbon.config import Settings
from gridcarbon.storage import Layer, Source, create_table, delta_storage_options, table_uri

from .spike_support import (
    CHANGES,
    INITIAL,
    MERGED,
    SCHEMA,
    arrow_table,
    create_with_rows,
    merge,
    open_table,
    read_rows,
)

pytestmark = pytest.mark.integration


def test_create_append_and_merge(spike_table: str, settings: Settings) -> None:
    create_table(spike_table, SCHEMA, settings)
    assert open_table(spike_table, settings).version() == 0
    assert read_rows(spike_table, settings) == []

    options = delta_storage_options(spike_table, settings).get_secret_value()
    write_deltalake(spike_table, arrow_table(INITIAL), mode="append", storage_options=options)
    assert open_table(spike_table, settings).version() == 1
    assert read_rows(spike_table, settings) == INITIAL

    metrics = merge(spike_table, settings, CHANGES)

    assert metrics["num_target_rows_inserted"] == 1
    assert metrics["num_target_rows_updated"] == 1
    assert open_table(spike_table, settings).version() == 2
    assert read_rows(spike_table, settings) == MERGED


def test_creating_an_existing_table_fails_and_keeps_its_rows(
    spike_table: str, settings: Settings
) -> None:
    create_with_rows(spike_table, settings, INITIAL)

    with pytest.raises(DeltaError, match="already exists"):
        create_table(spike_table, SCHEMA, settings)

    assert open_table(spike_table, settings).version() == 1
    assert read_rows(spike_table, settings) == INITIAL


def test_local_path_with_a_space_round_trips(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, settings: Settings
) -> None:
    root = (tmp_path / "lake with space").resolve()
    monkeypatch.setenv("GRIDCARBON_STORAGE_URI", str(root))
    uri = table_uri(str(root), Layer.SILVER, Source.EIA, "spike_space")
    directory = root / "silver" / "eia" / "spike_space"

    create_with_rows(uri, settings, INITIAL)
    merge(uri, settings, CHANGES)

    assert "lake%20with%20space" in uri
    assert Path(url2pathname(urlsplit(uri).path)) == directory
    # Written to the directory with the space, and nowhere under an encoded name.
    assert (directory / "_delta_log" / "00000000000000000002.json").is_file()
    assert list(directory.glob("*.parquet"))
    assert [path.name for path in tmp_path.iterdir()] == ["lake with space"]
    assert not [path for path in tmp_path.rglob("*") if "%" in path.name]
    table = open_table(uri, settings)
    assert table.table_uri.rstrip("/") == uri
    assert read_rows(uri, settings) == MERGED


def test_az_table_is_written_under_the_expected_blob_prefix(
    azurite_client: BlobServiceClient, azurite_root: str, settings: Settings
) -> None:
    uri = table_uri(azurite_root, Layer.SILVER, Source.EIA, "spike_blobs")

    create_with_rows(uri, settings, INITIAL)

    location = urlsplit(uri)
    prefix = f"{location.path.lstrip('/')}/"
    container = azurite_client.get_container_client(location.netloc)
    names = list(container.list_blob_names(name_starts_with=prefix))
    assert f"{prefix}_delta_log/00000000000000000000.json" in names
    assert f"{prefix}_delta_log/00000000000000000001.json" in names
    assert [name for name in names if name.endswith(".parquet")]
