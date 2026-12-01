import ast
import io
import re
import traceback
from collections.abc import Callable
from pathlib import Path, PurePath, PurePosixPath, PureWindowsPath

import pytest
import structlog

from gridcarbon import storage
from gridcarbon.config import ConfigError, Settings, load_settings
from gridcarbon.logging import configure_logging
from gridcarbon.storage import (
    Layer,
    delta_storage_options,
    duckdb_location,
    duckdb_setup_statements,
    table_uri,
)

# Azurite's public, documented development account: not a secret (see .gitleaks.toml).
AZURITE_KEY = (
    "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
)
ACCOUNT = "AccountName=devstoreaccount1"
KEY = f"AccountKey={AZURITE_KEY}"
ENDPOINT = "BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1"
CONNECTION_STRING = f"DefaultEndpointsProtocol=http;{ACCOUNT};{KEY};{ENDPOINT};"

AZ_ROOT = "az://lake/dev"

Access = Callable[[str, Settings], object]

ACCESS_HELPERS: list[Access] = [delta_storage_options, duckdb_setup_statements]

LAYOUT: list[tuple[str, str | None, str, str]] = [
    ("bronze", "eia", "region_data", "bronze/eia/region_data"),
    ("bronze", "entsoe", "actual_load", "bronze/entsoe/actual_load"),
    ("silver", "eia", "demand_hourly", "silver/eia/demand_hourly"),
    ("silver", "entsoe", "generation_by_type", "silver/entsoe/generation_by_type"),
    ("silver", "openmeteo", "weather_hourly", "silver/openmeteo/weather_hourly"),
    ("gold", None, "fct_generation_hourly", "gold/fct_generation_hourly"),
    ("gold", None, "dim_region", "gold/dim_region"),
    ("quarantine", "eia", "region_data", "quarantine/eia/region_data"),
    ("ops", None, "pipeline_runs", "ops/pipeline_runs"),
    ("ops", None, "watermarks", "ops/watermarks"),
    ("ops", None, "dq_results", "ops/dq_results"),
]


def azurite_settings(monkeypatch: pytest.MonkeyPatch, value: str = CONNECTION_STRING) -> Settings:
    monkeypatch.setenv("AZURITE_CONNECTION_STRING", value)
    return load_settings()


@pytest.mark.parametrize(("layer", "source", "dataset", "path"), LAYOUT)
def test_table_uri_follows_the_documented_layout(
    layer: str, source: str | None, dataset: str, path: str
) -> None:
    assert table_uri(AZ_ROOT, layer, source, dataset) == f"{AZ_ROOT}/{path}"


@pytest.mark.parametrize(("layer", "source", "dataset", "path"), LAYOUT)
def test_table_uri_builds_the_same_layout_locally(
    tmp_path: Path, layer: str, source: str | None, dataset: str, path: str
) -> None:
    root = (tmp_path / "lake").resolve()

    assert table_uri(str(root), layer, source, dataset) == f"{root.as_uri()}/{path}"


@pytest.mark.parametrize("layer", ["platinum", "Bronze", "", "bronze/eia", ".."])
def test_unknown_layer_is_rejected(layer: str) -> None:
    with pytest.raises(ValueError, match="unknown layer"):
        table_uri(AZ_ROOT, layer, "eia", "region_data")


@pytest.mark.parametrize("layer", ["bronze", "silver", "quarantine"])
@pytest.mark.parametrize("source", ["ercot", "EIA", "", "eia/..", ".."])
def test_unknown_source_is_rejected(layer: str, source: str) -> None:
    with pytest.raises(ValueError, match="unknown source"):
        table_uri(AZ_ROOT, layer, source, "region_data")


@pytest.mark.parametrize("layer", ["bronze", "silver", "quarantine"])
def test_missing_source_is_rejected(layer: str) -> None:
    with pytest.raises(ValueError, match="requires a source"):
        table_uri(AZ_ROOT, layer, None, "region_data")


@pytest.mark.parametrize(("layer", "dataset"), [("gold", "dim_region"), ("ops", "watermarks")])
def test_source_is_rejected_for_layers_without_one(layer: str, dataset: str) -> None:
    with pytest.raises(ValueError, match="takes no source"):
        table_uri(AZ_ROOT, layer, "eia", dataset)


def test_unknown_ops_table_is_rejected() -> None:
    with pytest.raises(ValueError, match="unknown ops table"):
        table_uri(AZ_ROOT, "ops", None, "audit_log")


@pytest.mark.parametrize(
    "dataset",
    ["", "..", "../ops", "a/b", "a\\b", "Region_Data", "region-data", "region data", "_x", "x_"],
)
def test_dataset_that_is_not_snake_case_is_rejected(dataset: str) -> None:
    with pytest.raises(ValueError, match="invalid dataset name"):
        table_uri(AZ_ROOT, "bronze", "eia", dataset)


def test_no_other_module_spells_out_a_layer_path() -> None:
    # A guard, not a proof: it catches literals such as "bronze/..." or f"{root}/gold".
    layers = "|".join(Layer)
    layer_path = re.compile(rf"(?:^|/)(?:{layers})/|/(?:{layers})$")
    package = Path(storage.__file__).parent
    others = [path for path in package.rglob("*.py") if path != Path(storage.__file__)]

    offenders = [
        f"{module.name}:{node.lineno}"
        for module in others
        for node in ast.walk(ast.parse(module.read_text(encoding="utf-8")))
        if isinstance(node, ast.Constant)
        and isinstance(node.value, str)
        and layer_path.search(node.value)
    ]

    assert others
    assert offenders == []


def test_local_path_with_spaces_is_percent_encoded(tmp_path: Path) -> None:
    root = tmp_path / "lake with space"

    uri = table_uri(str(root), "bronze", "eia", "region_data")

    assert uri.startswith("file:///")
    assert "/lake%20with%20space/bronze/eia/region_data" in uri
    assert " " not in uri


def test_relative_local_root_resolves_to_an_absolute_file_uri(tmp_path: Path) -> None:
    # The unit-test fixture makes `tmp_path` the working directory.
    uri = table_uri("./data/lake", "gold", None, "dim_region")

    assert uri.startswith("file:///")
    assert uri == f"{(tmp_path / 'data' / 'lake').resolve().as_uri()}/gold/dim_region"


def test_root_normalised_by_settings_is_accepted(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("GRIDCARBON_STORAGE_URI", "./lake with space")
    root = load_settings().require_storage_uri()

    uri = table_uri(root, "ops", None, "watermarks")

    # Appended as is: encoding again would turn %20 into %2520.
    assert uri == f"{root}/ops/watermarks"
    assert "%2520" not in uri


@pytest.mark.parametrize("root", ["file:///", "file:///data/lake/"])
def test_trailing_slash_of_a_file_root_is_not_doubled(root: str) -> None:
    uri = table_uri(root, "gold", None, "dim_region")

    assert uri == f"{root}gold/dim_region"


def test_az_root_with_trailing_slash_is_accepted() -> None:
    assert table_uri("az://lake/dev/", "gold", None, "dim_region") == (
        "az://lake/dev/gold/dim_region"
    )


@pytest.mark.parametrize("root", ["abfss://lake/dev", "abfss://lake@account.dfs.core.windows.net"])
def test_abfss_root_is_rejected_with_a_clear_message(root: str) -> None:
    with pytest.raises(ValueError, match=r"abfss:// is not supported, use az://"):
        table_uri(root, "bronze", "eia", "region_data")


# Pure paths of both flavours, so that each platform checks both.
LOCAL_DIRECTORIES: list[PurePath] = [
    PureWindowsPath("C:/data/lake"),
    PureWindowsPath("D:/Some User/lake with space"),
    PureWindowsPath("C:/data/a#b/100%/a%20b/lagoa-é"),
    PurePosixPath("/data/lake"),
    PurePosixPath("/home/some user/lake with space"),
    PurePosixPath("/data/a#b?c/100%/a%20b/lagoa-é"),
]


@pytest.mark.parametrize("directory", LOCAL_DIRECTORIES, ids=str)
def test_duckdb_location_of_a_local_table_is_the_plain_path(directory: PurePath) -> None:
    uri = table_uri(directory.as_uri(), "silver", "eia", "demand_hourly")

    location = duckdb_location(uri)

    assert location == (directory / "silver" / "eia" / "demand_hourly").as_posix()


@pytest.mark.parametrize("directory", LOCAL_DIRECTORIES, ids=str)
def test_duckdb_location_of_a_local_root_is_the_plain_path(directory: PurePath) -> None:
    assert duckdb_location(directory.as_uri()) == directory.as_posix()


def test_duckdb_location_accepts_a_local_path_on_this_platform(tmp_path: Path) -> None:
    root = (tmp_path / "lake with space").resolve()

    assert duckdb_location(str(root)) == root.as_posix()
    assert duckdb_location(root.as_uri()) == root.as_posix()


@pytest.mark.parametrize(
    "uri",
    ["az://lake/dev", "az://lake/dev/gold/dim_region", "az://lake/with%20percent/gold/x"],
)
def test_duckdb_location_leaves_az_uris_unchanged(uri: str) -> None:
    assert duckdb_location(uri) == uri


def test_duckdb_location_rejects_abfss() -> None:
    with pytest.raises(ValueError, match=r"abfss:// is not supported"):
        duckdb_location("abfss://lake/dev")


@pytest.mark.parametrize("helper", ACCESS_HELPERS)
def test_access_helpers_reject_abfss(monkeypatch: pytest.MonkeyPatch, helper: Access) -> None:
    settings = azurite_settings(monkeypatch)

    with pytest.raises(ValueError, match=r"abfss:// is not supported"):
        helper("abfss://lake/dev", settings)


@pytest.mark.parametrize("root", ["./data/lake", "file:///data/lake"])
def test_local_storage_needs_no_options_or_connection_string(root: str) -> None:
    settings = load_settings()

    assert delta_storage_options(root, settings).get_secret_value() == {}
    assert duckdb_setup_statements(root, settings).get_secret_value() == (
        "INSTALL delta;",
        "LOAD delta;",
    )


def test_az_storage_options_come_from_the_connection_string(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = azurite_settings(monkeypatch)

    assert delta_storage_options(AZ_ROOT, settings).get_secret_value() == {
        "account_name": "devstoreaccount1",
        "account_key": AZURITE_KEY,
        "endpoint": "http://127.0.0.1:10000/devstoreaccount1",
        "allow_http": "true",
        "use_emulator": "false",
    }


def test_az_storage_options_follow_the_configured_account_and_endpoint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = azurite_settings(
        monkeypatch,
        "accountname=other;accountkey=fake-key-000000;blobendpoint=http://azurite:12000/other",
    )

    options = delta_storage_options(AZ_ROOT, settings).get_secret_value()

    assert options["account_name"] == "other"
    assert options["account_key"] == "fake-key-000000"
    assert options["endpoint"] == "http://azurite:12000/other"


def test_az_storage_options_drop_the_trailing_slash_of_the_endpoint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = azurite_settings(monkeypatch, f"{ACCOUNT};{KEY};{ENDPOINT}/;")

    options = delta_storage_options(AZ_ROOT, settings).get_secret_value()

    assert options["endpoint"] == "http://127.0.0.1:10000/devstoreaccount1"


def test_az_duckdb_setup_creates_a_secret_from_the_connection_string(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = azurite_settings(monkeypatch)

    assert duckdb_setup_statements(AZ_ROOT, settings).get_secret_value() == (
        "INSTALL delta;",
        "LOAD delta;",
        "INSTALL azure;",
        "LOAD azure;",
        "CREATE OR REPLACE SECRET gridcarbon_storage "
        f"(TYPE azure, CONNECTION_STRING '{CONNECTION_STRING}');",
    )


def test_duckdb_setup_escapes_quotes_in_the_connection_string(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    value = f"{CONNECTION_STRING}Extra=x');DROP/**/TABLE/**/t;--"
    settings = azurite_settings(monkeypatch, value)

    secret_statement = duckdb_setup_statements(AZ_ROOT, settings).get_secret_value()[-1]

    assert "Extra=x'');DROP/**/TABLE/**/t;--');" in secret_statement


@pytest.mark.parametrize("helper", ACCESS_HELPERS)
def test_az_access_without_a_connection_string_names_the_variable(helper: Access) -> None:
    with pytest.raises(
        ConfigError, match="Missing required setting: set AZURITE_CONNECTION_STRING"
    ):
        helper(AZ_ROOT, load_settings())


@pytest.mark.parametrize("helper", ACCESS_HELPERS)
@pytest.mark.parametrize(
    ("value", "problem"),
    [
        (f"{KEY};{ENDPOINT}", "is missing AccountName"),
        (f"{ACCOUNT};{ENDPOINT}", "is missing AccountKey"),
        (f"{ACCOUNT};AccountKey=;{ENDPOINT}", "is missing AccountKey"),
        (f"{ACCOUNT};{KEY}", "is missing BlobEndpoint"),
        (f"{ACCOUNT};{KEY};BlobEndpoint=https://x.blob.core.windows.net", "needs an http://"),
        (f"{ACCOUNT};{KEY};BlobEndpoint=127.0.0.1:10000", "needs an http://"),
        (AZURITE_KEY, "is missing AccountName, AccountKey, BlobEndpoint"),
        (f"{CONNECTION_STRING} ", "contains whitespace"),
    ],
)
def test_incomplete_connection_string_fails_without_revealing_it(
    monkeypatch: pytest.MonkeyPatch, helper: Access, value: str, problem: str
) -> None:
    settings = azurite_settings(monkeypatch, value)

    with pytest.raises(ConfigError, match=f"AZURITE_CONNECTION_STRING {problem}") as raised:
        helper(AZ_ROOT, settings)

    assert AZURITE_KEY not in "".join(traceback.format_exception(raised.value))


@pytest.mark.parametrize("helper", ACCESS_HELPERS)
def test_repr_and_str_never_contain_the_account_key(
    monkeypatch: pytest.MonkeyPatch, helper: Access
) -> None:
    settings = azurite_settings(monkeypatch)

    result = helper(AZ_ROOT, settings)

    for text in (repr(result), str(result), f"{result}", repr([result]), repr(settings)):
        assert AZURITE_KEY not in text
    assert AZURITE_KEY not in str(settings.model_dump())


def test_logging_the_access_configuration_never_writes_the_account_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = azurite_settings(monkeypatch)
    stream = io.StringIO()
    configure_logging("DEBUG", stream)
    options = delta_storage_options(AZ_ROOT, settings)
    statements = duckdb_setup_statements(AZ_ROOT, settings)

    # Neutral field names: the protection must not depend on the redaction processor.
    structlog.get_logger("test").info(
        "configured %s %r",
        options,
        statements,
        options=options,
        nested={"statements": [statements]},
        loaded=settings,
    )

    output = stream.getvalue()
    assert "configured" in output
    assert AZURITE_KEY not in output
