"""Does the delta-rs client connect to the endpoint in `AZURITE_CONNECTION_STRING`?

Writes to the configured endpoint are covered by SQ-1; these tests move the endpoint.
"""

import secrets
import socket
from collections.abc import Iterator
from urllib.parse import urlsplit

import pytest
from deltalake import DeltaTable, write_deltalake

from gridcarbon.config import Settings, load_settings
from gridcarbon.storage import Layer, Source, delta_storage_options, table_uri

from .spike_support import INITIAL, arrow_table, create_with_rows

pytestmark = pytest.mark.integration

_EMULATOR_DEFAULT = "127.0.0.1:10000"


@pytest.fixture
def dead_endpoint() -> Iterator[str]:
    """`host:port` refusing connections: bound, so nothing else takes it, never listening."""
    with socket.socket() as reserved:
        reserved.bind(("127.0.0.1", 0))
        yield f"127.0.0.1:{reserved.getsockname()[1]}"


@pytest.fixture
def real_table(azurite_root: str, settings: Settings) -> str:
    """A table in the running Azurite."""
    uri = table_uri(azurite_root, Layer.SILVER, Source.EIA, f"endpoint_{secrets.token_hex(8)}")
    create_with_rows(uri, settings, INITIAL)
    return uri


def redirected_options(monkeypatch: pytest.MonkeyPatch, uri: str, host: str) -> dict[str, str]:
    """Production options for a connection string whose BlobEndpoint is on `host`."""
    current = delta_storage_options(uri, load_settings()).get_secret_value()
    account = current["account_name"]
    monkeypatch.setenv(
        "AZURITE_CONNECTION_STRING",
        f"AccountName={account};AccountKey={current['account_key']};"
        f"BlobEndpoint=http://{host}/{account};",
    )
    options = delta_storage_options(uri, load_settings()).get_secret_value()
    # No retries: with the defaults a refused connection takes about 25 seconds to fail.
    return {**options, "max_retries": "0"}


@pytest.mark.parametrize(
    "use_emulator_variable",
    [None, "true"],
    ids=["variable unset", "AZURE_STORAGE_USE_EMULATOR=true"],
)
@pytest.mark.parametrize("operation", ["open", "create", "append"])
def test_client_connects_to_the_configured_endpoint(
    monkeypatch: pytest.MonkeyPatch,
    real_table: str,
    dead_endpoint: str,
    operation: str,
    use_emulator_variable: str | None,
) -> None:
    if use_emulator_variable is None:
        monkeypatch.delenv("AZURE_STORAGE_USE_EMULATOR", raising=False)
    else:
        monkeypatch.setenv("AZURE_STORAGE_USE_EMULATOR", use_emulator_variable)
    options = redirected_options(monkeypatch, real_table, dead_endpoint)

    with pytest.raises(OSError) as raised:
        if operation == "open":
            DeltaTable(real_table, storage_options=options)
        elif operation == "create":
            DeltaTable.create(
                f"{real_table}_new", arrow_table(INITIAL).schema, storage_options=options
            )
        else:
            write_deltalake(
                real_table, arrow_table(INITIAL), mode="append", storage_options=options
            )

    message = str(raised.value)
    assert f"http://{dead_endpoint}/{options['account_name']}" in message
    assert _EMULATOR_DEFAULT not in message


def test_emulator_mode_would_ignore_the_configured_endpoint(
    monkeypatch: pytest.MonkeyPatch, real_table: str, dead_endpoint: str, settings: Settings
) -> None:
    """Why the options set `use_emulator` to false."""
    configured = delta_storage_options(real_table, settings).get_secret_value()["endpoint"]
    if urlsplit(configured).netloc != _EMULATOR_DEFAULT:
        pytest.skip(f"needs Azurite at the emulator default, {_EMULATOR_DEFAULT}")
    options = redirected_options(monkeypatch, real_table, dead_endpoint)

    table = DeltaTable(real_table, storage_options={**options, "use_emulator": "true"})

    # Reached the real Azurite, although the endpoint points somewhere else.
    assert table.version() == 1
