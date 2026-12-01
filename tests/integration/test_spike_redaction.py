"""NFR-2 against the real clients: failures of `az://` access must not leak the key.

delta-rs: an authentication failure. Its 403 does not echo the key, so those tests do
not exercise the redactor. DuckDB: a broken setup statement, which does echo the key.
Run with `-s` to see the logged lines.
"""

import base64
import io
import logging
import secrets
import traceback
import warnings
from collections.abc import Iterator
from urllib.parse import quote

import duckdb
import pytest
import structlog
from deltalake import DeltaTable
from pydantic import Secret

from gridcarbon import storage
from gridcarbon.config import Settings, load_settings
from gridcarbon.logging import configure_logging, run_context
from gridcarbon.storage import (
    Layer,
    Source,
    create_table,
    delta_storage_options,
    table_uri,
)

from .spike_support import INITIAL, SCHEMA, create_with_rows

pytestmark = pytest.mark.integration

_AZ_ROOT = "az://probe/probe"  # DuckDB setup does not access the storage


@pytest.fixture
def log_stream() -> Iterator[io.StringIO]:
    """Our logging, at DEBUG so that anything the client library logs is captured too."""
    root = logging.getLogger()
    handlers, level = root.handlers, root.level
    with warnings.catch_warnings():
        stream = io.StringIO()
        configure_logging("DEBUG", stream)
        yield stream
        logging.captureWarnings(False)
    root.handlers, root.level = handlers, level
    structlog.reset_defaults()


def forms_of(key: str) -> list[str]:
    """The ways the key could show up, including a recognisable part of it."""
    raw = base64.b64decode(key)
    return [key, key[:16], key[-16:], quote(key, safe=""), raw.hex(), repr(raw)[2:34]]


@pytest.mark.parametrize("operation", ["open", "create"])
def test_authentication_failure_does_not_log_the_key(
    monkeypatch: pytest.MonkeyPatch,
    azurite_root: str,
    settings: Settings,
    log_stream: io.StringIO,
    capfd: pytest.CaptureFixture[str],
    operation: str,
) -> None:
    uri = table_uri(azurite_root, Layer.SILVER, Source.EIA, f"auth_{operation}")
    create_with_rows(uri, settings, INITIAL)  # with the right key: the table is there
    account = delta_storage_options(uri, settings).get_secret_value()["account_name"]
    endpoint = delta_storage_options(uri, settings).get_secret_value()["endpoint"]
    # Generated, so no key-shaped literal is committed.
    wrong_key = base64.b64encode(secrets.token_bytes(64)).decode()
    monkeypatch.setenv(
        "AZURITE_CONNECTION_STRING",
        f"AccountName={account};AccountKey={wrong_key};BlobEndpoint={endpoint}",
    )
    wrong = load_settings()

    with run_context(run_id="spike-auth"):
        try:
            if operation == "open":
                options = delta_storage_options(uri, wrong).get_secret_value()
                DeltaTable(uri, storage_options=options)
            else:
                create_table(f"{uri}_new", SCHEMA, wrong)
        except Exception as error:  # delta-rs raises different types per operation
            raw = "".join(traceback.format_exception(error)) + repr(error)
            structlog.get_logger("spike").exception(
                "storage authentication failed", error=str(error), error_repr=repr(error)
            )
        else:
            pytest.fail("the wrong key was accepted")

    logged = log_stream.getvalue()
    console = "".join(capfd.readouterr())
    # It is an authentication failure, and it was logged.
    assert "403" in logged
    assert "storage authentication failed" in logged
    for text in (logged, console, raw):
        for form in forms_of(wrong_key):
            assert form not in text
        # Nor the signature derived from the key, as sent in the Authorization header.
        assert f"SharedKey {account}:" not in text
    print(logged)


# Long enough that a random key cannot match by chance, short enough to catch the part
# left over when a message truncates a long SQL line.
_FRAGMENT_LENGTH = 12


def shows_key(text: str, key: str) -> bool:
    fragments = (
        key[start : start + _FRAGMENT_LENGTH] for start in range(len(key) - _FRAGMENT_LENGTH + 1)
    )
    return any(form in text for form in (*forms_of(key), *fragments))


@pytest.fixture
def echoed_key(monkeypatch: pytest.MonkeyPatch, settings: Settings) -> str:
    """A fake account key that DuckDB will quote back when setting up `az://` access.

    The key ends the connection string and the secret statement has a syntax error right
    after that string, so the SQL quoted by the parser error covers the key.
    """
    options = delta_storage_options(_AZ_ROOT, settings).get_secret_value()
    # Generated, so no key-shaped literal is committed.
    key = base64.b64encode(secrets.token_bytes(64)).decode()
    assert len(key) == 88  # the length of a real account key
    monkeypatch.setenv(
        "AZURITE_CONNECTION_STRING",
        f"DefaultEndpointsProtocol=http;AccountName={options['account_name']};"
        f"BlobEndpoint={options['endpoint']};AccountKey={key};",
    )
    intact = storage.duckdb_setup_statements

    def broken(root: str, settings: Settings) -> Secret[tuple[str, ...]]:
        *others, secret = intact(root, settings).get_secret_value()
        assert secret.startswith("CREATE OR REPLACE SECRET")
        assert secret.endswith(f"AccountKey={key};');")
        return Secret((*others, secret.removesuffix(");") + " 1 2);"))

    monkeypatch.setattr(storage, "duckdb_setup_statements", broken)
    return key


def test_duckdb_quotes_the_key_in_a_parser_error(echoed_key: str, log_stream: io.StringIO) -> None:
    """Control: why `configure_duckdb` drops DuckDB's message.

    If this fails, DuckDB no longer quotes the key here and the next test proves nothing.
    """
    statements = storage.duckdb_setup_statements(_AZ_ROOT, load_settings()).get_secret_value()

    with duckdb.connect() as connection:
        for statement in statements[:-1]:
            connection.execute(statement)
        with pytest.raises(duckdb.ParserException) as raised:
            connection.execute(statements[-1])
    structlog.get_logger("spike").error("raw duckdb error", error=str(raised.value))

    assert shows_key(str(raised.value), echoed_key)
    # The quote starts after `AccountKey=`, so redaction by name misses it.
    assert shows_key(log_stream.getvalue(), echoed_key)


def test_configure_duckdb_does_not_expose_the_key(
    echoed_key: str, log_stream: io.StringIO, capfd: pytest.CaptureFixture[str]
) -> None:
    with run_context(run_id="spike-duckdb-setup"), duckdb.connect() as connection:
        with pytest.raises(storage.DuckDBSetupError) as raised:
            storage.configure_duckdb(connection, _AZ_ROOT, load_settings())
        error = raised.value
        structlog.get_logger("spike").error(
            "duckdb storage setup failed",
            error=str(error),
            error_repr=repr(error),
            exc_info=error,
        )

    logged = log_stream.getvalue()
    console = "".join(capfd.readouterr())
    text = "".join(traceback.format_exception(error)) + str(error) + repr(error)
    surfaces = {"structured log": logged, "console": console, "exception text": text}
    # Names only, so that a failure says where the key showed up.
    assert [name for name, content in surfaces.items() if shows_key(content, echoed_key)] == []
    # The parser error was the failure, and the traceback was logged.
    assert str(error) == "DuckDB storage setup failed (ParserException)"
    assert "Traceback" in logged
    assert error.__cause__ is None
    assert error.__context__ is None
    print(logged)
