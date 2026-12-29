"""Azurite fixtures shared by the integration tests (specs/001, AC-2).

Start the emulator with `docker compose up -d azurite`. If it is unreachable the whole
suite is skipped, except when `CI` is set: there it fails, so that a broken service
container cannot pass as a green job.

The repository's `.env` is never read: settings come from the environment only, so export
`AZURITE_CONNECTION_STRING` (its value is in `.env.example`).
"""

import os
import secrets
import socket
from collections.abc import Iterator
from pathlib import Path
from typing import NoReturn

import pytest
from azure.core.exceptions import ServiceRequestError, ServiceResponseError
from azure.storage.blob import BlobServiceClient

from gridcarbon.config import ConfigError, Settings, load_settings
from gridcarbon.storage import Layer, Source, delta_storage_options, table_uri

_TIMEOUT_SECONDS = 5


@pytest.fixture(scope="session", autouse=True)
def without_dotenv(tmp_path_factory: pytest.TempPathFactory) -> Iterator[None]:
    """Run from an empty directory, so that `Settings` finds no `.env`.

    A change of directory rather than of `Settings.model_config`, because spawned writer
    processes (SQ-3) inherit the first and not the second.
    """
    with pytest.MonkeyPatch.context() as patch:
        patch.chdir(tmp_path_factory.mktemp("no-dotenv"))
        yield


@pytest.fixture(autouse=True)
def without_alerting(monkeypatch: pytest.MonkeyPatch) -> None:
    """A developer's exported webhook must never receive a message from a test."""
    monkeypatch.delenv("GRIDCARBON_ALERT_WEBHOOK_URL", raising=False)


@pytest.fixture(scope="session", autouse=True)
def azurite_client(without_dotenv: None) -> Iterator[BlobServiceClient]:
    """Blob client for the emulator; autouse, so every test depends on it being reachable."""
    try:
        settings = load_settings()
        connection_string = settings.require_azurite_connection_string()
        # Reuses the production validation, which rejects anything but an http://
        # endpoint: the tests create and delete containers, never on a real account.
        options = delta_storage_options("az://probe/probe", settings).get_secret_value()
    except ConfigError as error:
        _fail(f"{error}. Integration tests do not read .env: export the variable.")

    with BlobServiceClient.from_connection_string(
        connection_string.get_secret_value(),
        # Fail fast: the SDK's default retries wait for many seconds before giving up.
        retry_total=0,
        connection_timeout=_TIMEOUT_SECONDS,
        read_timeout=_TIMEOUT_SECONDS,
    ) as client:
        try:
            client.get_service_properties()
        except (ServiceRequestError, ServiceResponseError) as error:
            # Only the error type: the full SDK message is long and adds nothing here.
            _unavailable(
                f"Azurite is unreachable at {options['endpoint']} ({type(error).__name__}). "
                "Start it with `docker compose up -d azurite`."
            )
        yield client


@pytest.fixture(scope="session")
def azurite_root(azurite_client: BlobServiceClient) -> Iterator[str]:
    """`az://` root in a container that exists only for this test session."""
    name = f"gridcarbon-it-{secrets.token_hex(8)}"
    container = azurite_client.create_container(name)
    yield f"az://{name}/lake"
    container.delete_container()


@pytest.fixture
def settings() -> Settings:
    return load_settings()


@pytest.fixture
def dead_endpoint() -> Iterator[str]:
    """`host:port` refusing connections: bound, so nothing else takes it, never listening."""
    with socket.socket() as reserved:
        reserved.bind(("127.0.0.1", 0))
        yield f"127.0.0.1:{reserved.getsockname()[1]}"


@pytest.fixture(params=["lake", "lake with space", "az"])
def storage_root(
    request: pytest.FixtureRequest,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    azurite_root: str,
) -> str:
    """Two local roots (one needing percent-encoding) and one on Azurite."""
    if request.param == "az":
        return azurite_root
    monkeypatch.setenv("GRIDCARBON_STORAGE_URI", str(tmp_path / request.param))
    return load_settings().require_storage_uri()


@pytest.fixture
def spike_table(storage_root: str) -> str:
    """URI of a table that does not exist yet; unique, as the Azurite container is shared."""
    return table_uri(storage_root, Layer.SILVER, Source.EIA, f"spike_{secrets.token_hex(8)}")


def _unavailable(message: str) -> NoReturn:
    if os.environ.get("CI"):
        _fail(message)
    pytest.skip(message)


def _fail(message: str) -> NoReturn:
    """Fail with the message alone, without the exception that is being handled."""
    # `pytest.fail` cannot say `from None`, so raise its exception directly.
    raise pytest.fail.Exception(message, pytrace=False) from None
