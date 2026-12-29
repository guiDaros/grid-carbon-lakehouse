"""Table paths, storage access and table creation (FR-5, FR-7, ADR-0009, ADR-0011).

`table_uri` is the only function that builds table paths; the layout is the one in
`docs/design-doc.md` section 4. A root is anything `GRIDCARBON_STORAGE_URI` accepts
(local path or `az://<container>/<prefix>`) or the `file:///` URI that `Settings`
normalised it to.

Access configuration embeds the account key, so it is returned wrapped in
`pydantic.Secret`: call `get_secret_value()` only where it is handed to the library,
and never log the result. Execute the DuckDB statements with `configure_duckdb` only.
`create_table` is the only function that performs I/O against the storage;
`configure_duckdb` may download DuckDB extensions.
"""

import re
from collections.abc import Sequence
from enum import StrEnum
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import unquote, urlsplit

import duckdb
from deltalake import DeltaTable, Schema
from pydantic import Secret

from gridcarbon.config import ConfigError, Settings, normalise_storage_uri


class DuckDBSetupError(RuntimeError):
    """A DuckDB storage setup statement failed. Never carries DuckDB's own message."""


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
_OPS_TABLES = ("pipeline_runs", "watermarks", "dq_results", "alerts")
# snake_case, which also keeps separators and `..` out of paths.
_TABLE_NAME = re.compile(r"[a-z][a-z0-9]*(_[a-z0-9]+)*")

_FILE_PREFIX = "file:///"
_AZ_PREFIX = "az://"
# The path of a file URI that starts with a Windows drive letter, e.g. "/C:/data".
_DRIVE_PATH = re.compile(r"/[A-Za-z]:")

_CONNECTION_STRING_VARIABLE = "AZURITE_CONNECTION_STRING"
_DUCKDB_SECRET_NAME = "gridcarbon_storage"  # noqa: S105 - name of the DuckDB secret object

# Delta protocol of every table: the legacy versions, which cannot carry table features
# (those need reader 3 / writer 7), so that DuckDB can read what delta-rs writes (SQ-6).
# Raising either number is a compatibility change: re-run the spike tests first.
MIN_READER_VERSION = 1
MIN_WRITER_VERSION = 2
_PROTOCOL_CONFIGURATION = {
    "delta.minReaderVersion": str(MIN_READER_VERSION),
    "delta.minWriterVersion": str(MIN_WRITER_VERSION),
}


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


def lock_uri(root: str) -> str:
    """The URI of the single-flight lock of the lake at `root` (specs/006, D-4). Not a table."""
    return "/".join([_normalise_root(root).removesuffix("/"), Layer.OPS.value, "run.lock"])


def local_path(uri: str) -> Path:
    """The filesystem path of a local URI."""
    if is_azure(uri):
        raise ValueError("not a local location")
    return Path(duckdb_location(uri))


def azure_blob(uri: str, settings: Settings) -> tuple[Secret[str], str, str]:
    """(connection string, container, blob name) of an `az://` URI, for the Azure SDK.

    Raises `ConfigError` if the connection string is missing or incomplete.
    """
    if not is_azure(uri):
        raise ValueError("not an az:// location")
    _parse_connection_string(settings)  # the same checks as for delta-rs: emulator only
    container, _, name = _normalise_root(uri).removeprefix(_AZ_PREFIX).partition("/")
    connection_string = settings.require_azurite_connection_string().get_secret_value()
    return Secret(connection_string), container, name


def delta_storage_options(root: str, settings: Settings) -> Secret[dict[str, str]]:
    """Return the delta-rs `storage_options` needed to access `root`.

    Empty for a local root. For `az://`, the Azurite connection is read from settings;
    raises `ConfigError` if it is missing or incomplete.
    """
    if not is_azure(root):
        return Secret({})

    connection = _parse_connection_string(settings)
    return Secret(
        {
            "account_name": connection["accountname"],
            "account_key": connection["accountkey"],
            # The account endpoint, path included.
            "endpoint": connection["blobendpoint"].removesuffix("/"),
            "allow_http": "true",
            # Emulator mode ignores the endpoint and connects to 127.0.0.1:10000. Explicit,
            # so that AZURE_STORAGE_USE_EMULATOR in the environment cannot turn it on.
            "use_emulator": "false",
        }
    )


def duckdb_setup_statements(root: str, settings: Settings) -> Secret[tuple[str, ...]]:
    """Return the SQL statements to run before `delta_scan` can read tables under `root`.

    Pass table URIs to `delta_scan` through `duckdb_location`. The statements are not
    executed here: use `configure_duckdb`, which keeps the key out of errors. For `az://`
    they include a temporary DuckDB secret holding the connection string; raises
    `ConfigError` if it is missing or incomplete.
    """
    statements = ["INSTALL delta;", "LOAD delta;"]
    if is_azure(root):
        _parse_connection_string(settings)  # fail here rather than at the first query
        connection_string = settings.require_azurite_connection_string().get_secret_value()
        statements += [
            "INSTALL azure;",
            "LOAD azure;",
            f"CREATE OR REPLACE SECRET {_DUCKDB_SECRET_NAME} "
            f"(TYPE azure, CONNECTION_STRING {_sql_literal(connection_string)});",
        ]
    return Secret(tuple(statements))


def configure_duckdb(connection: duckdb.DuckDBPyConnection, root: str, settings: Settings) -> None:
    """Run the setup statements so that `connection` can `delta_scan` tables under `root`.

    If one fails, raises `DuckDBSetupError` naming only the class of the original error:
    DuckDB quotes the failing SQL, which for `az://` holds the account key, sometimes cut
    where redaction by name cannot recognise it. Raises `ConfigError` for a missing or
    incomplete connection string.
    """
    failure = _execute_statements(connection, duckdb_setup_statements(root, settings))
    if failure is not None:
        raise DuckDBSetupError(f"DuckDB storage setup failed ({failure})") from None


def _execute_statements(
    connection: duckdb.DuckDBPyConnection, statements: Secret[tuple[str, ...]]
) -> str | None:
    """Execute in order; return the class name of the first error, or `None`.

    Returns instead of raising, so that the error raised by the caller keeps neither the
    original exception (not even as `__context__`) nor this frame, which holds the SQL.
    """
    try:
        for statement in statements.get_secret_value():
            connection.execute(statement)
    except Exception as error:  # whatever the type, its message may quote the SQL
        return type(error).__name__
    return None


def duckdb_location(uri: str) -> str:
    """Return what to give DuckDB's `delta_scan` for the table or root at `uri`.

    A local `file:///` URI becomes the plain, decoded path with forward slashes
    (`C:/data/lake`, `/data/lake`): on Windows the `delta` extension cannot open the
    data files of a `file:///` URI. `az://` URIs are returned unchanged.
    """
    normalised = _normalise_root(uri)
    if not normalised.startswith(_FILE_PREFIX):
        return normalised
    # Not `url2pathname`, whose result depends on the platform running the code.
    path = unquote(normalised.removeprefix("file://"))
    return path[1:] if _DRIVE_PATH.match(path) else path


def create_table(
    uri: str, schema: Schema, settings: Settings, partition_by: Sequence[str] | None = None
) -> DeltaTable:
    """Create an empty Delta table at `uri` (from `table_uri`) with the pinned protocol.

    `partition_by` names the partition columns, in order; `None` or empty for none.
    Raises `ValueError`, writing nothing, if a partition column is not in `schema` or is
    repeated, or if `schema` needs a table feature (e.g. a timestamp without time zone).
    An existing table is an error, never overwritten.
    """
    partition_columns = list(partition_by or ())
    _check_partition_columns(schema, partition_columns)
    _check_schema_fits_protocol(schema, partition_columns)
    return DeltaTable.create(
        uri,
        schema,
        mode="error",
        partition_by=partition_columns or None,
        configuration=_PROTOCOL_CONFIGURATION,
        storage_options=delta_storage_options(uri, settings).get_secret_value(),
    )


def _check_partition_columns(schema: Schema, partition_columns: list[str]) -> None:
    # delta-rs 1.7.0 raises on an unknown partition column only after committing version
    # 0, leaving a table that `is_deltatable` accepts but that cannot be opened.
    names = {field.name for field in schema.fields}
    unknown = [column for column in partition_columns if column not in names]
    if unknown:
        raise ValueError(f"partition columns not in the schema: {', '.join(unknown)}")
    if len(set(partition_columns)) != len(partition_columns):
        raise ValueError(f"partition columns repeated: {', '.join(partition_columns)}")


def _check_schema_fits_protocol(schema: Schema, partition_columns: list[str]) -> None:
    # delta-rs upgrades the protocol silently, despite the pinned versions, when a type
    # needs a feature. Ask it on a throwaway local table instead of listing such types.
    with TemporaryDirectory() as directory:
        protocol = DeltaTable.create(
            Path(directory).as_uri(),
            schema,
            partition_by=partition_columns or None,
            configuration=_PROTOCOL_CONFIGURATION,
        ).protocol()

    features = sorted({*(protocol.reader_features or []), *(protocol.writer_features or [])})
    versions = (protocol.min_reader_version, protocol.min_writer_version)
    if features or versions != (MIN_READER_VERSION, MIN_WRITER_VERSION):
        raise ValueError(
            f"schema needs Delta protocol {versions[0]}/{versions[1]} with features "
            f"{', '.join(features) or 'none'}; only {MIN_READER_VERSION}/{MIN_WRITER_VERSION} "
            "without features is allowed (timestamps must be UTC, microsecond precision)"
        )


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


def is_azure(root: str) -> bool:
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
