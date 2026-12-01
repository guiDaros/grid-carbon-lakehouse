"""NFR-2 against the real client: an `az://` authentication failure must not leak the key.

This client's 403 does not echo the key, so these tests do not exercise the redactor.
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

import pytest
import structlog
from deltalake import DeltaTable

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
