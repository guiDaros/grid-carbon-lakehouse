"""Table paths and storage access for delta-rs and DuckDB (FR-5, FR-7, ADR-0011).

`table_uri` is the only function that builds table paths; the layout is the one in
`docs/design-doc.md` section 4. A root is anything `GRIDCARBON_STORAGE_URI` accepts
(local path or `az://<container>/<prefix>`) or the `file:///` URI that `Settings`
normalised it to.

Access configuration embeds the account key, so it is returned wrapped in
`pydantic.Secret`: call `get_secret_value()` only where it is handed to the library,
and never log the result. Nothing here performs I/O against the storage.
"""

import re
from enum import StrEnum
from urllib.parse import urlsplit

from pydantic import Secret

from gridcarbon.config import ConfigError, Settings, normalise_storage_uri


class Layer(StrEnum):
    BRONZE = "bronze"
    SILVER = "silver"
    GOLD = "gold"
    QUARANTINE = "quarantine"
    OPS = "ops"


class Source(StrEnum):
    EIA = "eia"
    ENTSOE = "entsoe"
    OPENMETEO = "openmeteo"


# Layers laid out as <layer>/<source>/<dataset>; gold and ops have no source level.
_SOURCE_LAYERS = frozenset({Layer.BRONZE, Layer.SILVER, Layer.QUARANTINE})
_OPS_TABLES = ("pipeline_runs", "watermarks", "dq_results")
# snake_case, which also keeps separators and `..` out of paths.
_TABLE_NAME = re.compile(r"[a-z][a-z0-9]*(_[a-z0-9]+)*")

_FILE_PREFIX = "file:///"
_AZ_PREFIX = "az://"

_CONNECTION_STRING_VARIABLE = "AZURITE_CONNECTION_STRING"
_DUCKDB_SECRET_NAME = "gridcarbon_storage"  # noqa: S105 - name of the DuckDB secret object


def table_uri(root: str, layer: str, source: str | None, dataset: str) -> str:
    """Return the URI of one table under `root`.

    `source` is required for bronze, silver and quarantine and must be `None` for gold
    and ops. `dataset` is the table directory: the model name for gold, and one of
    the fixed operational tables for ops. Raises `ValueError` for anything else.
    """
    checked_layer = _check_layer(layer)
    if checked_layer in _SOURCE_LAYERS:
        segments = [checked_layer.value, _check_source(checked_layer, source).value]
    elif source is not None:
        raise ValueError(f"layer {checked_layer.value!r} takes no source, pass None")
    else:
        segments = [checked_layer.value]

    if checked_layer is Layer.OPS and dataset not in _OPS_TABLES:
        raise ValueError(f"unknown ops table {dataset!r}, expected one of {', '.join(_OPS_TABLES)}")
    if not _TABLE_NAME.fullmatch(dataset):
        raise ValueError(f"invalid dataset name {dataset!r}, expected snake_case")

    base = _normalise_root(root).removesuffix("/")
    return "/".join([base, *segments, dataset])


def delta_storage_options(root: str, settings: Settings) -> Secret[dict[str, str]]:
    """Return the delta-rs `storage_options` needed to access `root`.

    Empty for a local root. For `az://`, the Azurite connection is read from settings;
    raises `ConfigError` if it is missing or incomplete.
    """
    if not _is_azure(root):
        return Secret({})

    connection = _parse_connection_string(settings)
    endpoint = urlsplit(connection["blobendpoint"])
    return Secret(
        {
            "account_name": connection["accountname"],
            "account_key": connection["accountkey"],
            # Without the account path: in emulator mode the client appends it.
            "endpoint": f"{endpoint.scheme}://{endpoint.netloc}",
            "use_emulator": "true",
            "allow_http": "true",
        }
    )


def duckdb_setup_statements(root: str, settings: Settings) -> Secret[tuple[str, ...]]:
    """Return the SQL statements to run before `delta_scan` can read tables under `root`.

    The statements are not executed here. For `az://` they include a temporary DuckDB
    secret holding the connection string; raises `ConfigError` if it is missing or
    incomplete.
    """
    statements = ["INSTALL delta;", "LOAD delta;"]
    if _is_azure(root):
        _parse_connection_string(settings)  # fail here rather than at the first query
        connection_string = settings.require_azurite_connection_string().get_secret_value()
        statements += [
            "INSTALL azure;",
            "LOAD azure;",
            f"CREATE OR REPLACE SECRET {_DUCKDB_SECRET_NAME} "
            f"(TYPE azure, CONNECTION_STRING {_sql_literal(connection_string)});",
        ]
    return Secret(tuple(statements))


def _check_layer(layer: str) -> Layer:
    try:
        return Layer(layer)
    except ValueError:
        allowed = ", ".join(Layer)
        raise ValueError(f"unknown layer {layer!r}, expected one of {allowed}") from None


def _check_source(layer: Layer, source: str | None) -> Source:
    allowed = ", ".join(Source)
    if source is None:
        raise ValueError(f"layer {layer.value!r} requires a source, one of {allowed}")
    try:
        return Source(source)
    except ValueError:
        raise ValueError(f"unknown source {source!r}, expected one of {allowed}") from None


def _normalise_root(root: str) -> str:
    # `Settings` already turned local paths into file:/// URIs, which the
    # normaliser (written for the user-supplied value) does not accept.
    if root.startswith(_FILE_PREFIX):
        return root
    return normalise_storage_uri(root)


def _is_azure(root: str) -> bool:
    return _normalise_root(root).startswith(_AZ_PREFIX)


def _parse_connection_string(settings: Settings) -> dict[str, str]:
    """Split `Name=value;...` into a dict with lower-case names."""
    value = settings.require_azurite_connection_string().get_secret_value()
    parts: dict[str, str] = {}
    for entry in value.split(";"):
        # Only the first "=" separates: base64 account keys end in "=".
        name, _, item = entry.partition("=")
        parts[name.lower()] = item

    required = ("AccountName", "AccountKey", "BlobEndpoint")
    missing = [name for name in required if not parts.get(name.lower())]
    if missing:
        raise ConfigError(
            f"Invalid setting: {_CONNECTION_STRING_VARIABLE} is missing {', '.join(missing)}"
        )
    # Emulator only: a real account (https) must not be reached with these options.
    endpoint = urlsplit(parts["blobendpoint"])
    if endpoint.scheme != "http" or not endpoint.netloc:
        raise ConfigError(
            f"Invalid setting: {_CONNECTION_STRING_VARIABLE} needs an http:// BlobEndpoint"
        )
    return parts


def _sql_literal(value: str) -> str:
    escaped = value.replace("'", "''")
    return f"'{escaped}'"
