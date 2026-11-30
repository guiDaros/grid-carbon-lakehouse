import shutil
import traceback
from collections.abc import Callable
from pathlib import Path

import pytest

from gridcarbon.config import ConfigError, Settings, load_settings

REPO_ROOT = Path(__file__).parents[2]
FAKE_KEY = "fake-key-000000"

Require = Callable[[Settings], object]

CREDENTIALS: list[tuple[str, Require]] = [
    ("EIA_API_KEY", Settings.require_eia_api_key),
    ("ENTSOE_API_TOKEN", Settings.require_entsoe_api_token),
]
REQUIRED_WHEN_USED: list[tuple[str, Require]] = [
    ("GRIDCARBON_STORAGE_URI", Settings.require_storage_uri),
    *CREDENTIALS,
]


def missing_message(variable: str) -> str:
    return f"Missing required setting: set {variable} "


def test_loads_with_nothing_configured() -> None:
    settings = load_settings()

    assert settings.log_level == "INFO"
    assert settings.storage_uri is None
    assert settings.eia_api_key is None
    assert settings.entsoe_api_token is None


@pytest.mark.parametrize(("variable", "require"), REQUIRED_WHEN_USED)
def test_unset_setting_fails_when_required(variable: str, require: Require) -> None:
    settings = load_settings()

    with pytest.raises(ConfigError, match=missing_message(variable)):
        require(settings)


@pytest.mark.parametrize(("variable", "require"), REQUIRED_WHEN_USED)
def test_empty_setting_counts_as_missing(
    monkeypatch: pytest.MonkeyPatch, variable: str, require: Require
) -> None:
    monkeypatch.setenv(variable, "")
    settings = load_settings()

    with pytest.raises(ConfigError, match=missing_message(variable)):
        require(settings)


@pytest.mark.parametrize(("variable", "require"), CREDENTIALS)
def test_whitespace_only_credential_counts_as_missing(
    monkeypatch: pytest.MonkeyPatch, variable: str, require: Require
) -> None:
    monkeypatch.setenv(variable, "   ")
    settings = load_settings()

    with pytest.raises(ConfigError, match=missing_message(variable)):
        require(settings)


@pytest.mark.parametrize("value", ["   ", " abfss://lake/dev", "./data/lake "])
def test_blank_or_padded_storage_uri_is_rejected(
    monkeypatch: pytest.MonkeyPatch, value: str
) -> None:
    monkeypatch.setenv("GRIDCARBON_STORAGE_URI", value)

    with pytest.raises(ConfigError, match="GRIDCARBON_STORAGE_URI"):
        load_settings()


@pytest.mark.parametrize(("variable", "require"), CREDENTIALS)
@pytest.mark.parametrize(
    "value",
    ["fake key-000000", "fake-key-000000\n", "fake-key\x07000000"],
    ids=["inner-space", "trailing-newline", "control-character"],
)
def test_malformed_credential_fails_without_revealing_it(
    monkeypatch: pytest.MonkeyPatch, variable: str, require: Require, value: str
) -> None:
    monkeypatch.setenv(variable, value)
    settings = load_settings()

    with pytest.raises(ConfigError, match=f"Invalid setting: {variable} ") as raised:
        require(settings)

    assert value.strip() not in str(raised.value)


def test_unrelated_commands_are_not_blocked_by_missing_credentials(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("GRIDCARBON_STORAGE_URI", "az://lake/dev")

    assert load_settings().require_storage_uri() == "az://lake/dev"


def test_credentials_are_read_from_unprefixed_variables_and_masked(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("EIA_API_KEY", FAKE_KEY)
    monkeypatch.setenv("ENTSOE_API_TOKEN", FAKE_KEY)

    settings = load_settings()

    assert settings.require_eia_api_key().get_secret_value() == FAKE_KEY
    assert settings.require_entsoe_api_token().get_secret_value() == FAKE_KEY
    assert FAKE_KEY not in repr(settings)
    assert FAKE_KEY not in str(settings.model_dump())


def test_reads_dotenv_and_ignores_unknown_entries(tmp_path: Path) -> None:
    (tmp_path / ".env").write_text(
        f"GRIDCARBON_STORAGE_URI=az://lake/dev\nEIA_API_KEY={FAKE_KEY}\nOTHER_COMPONENT=1\n",
        encoding="utf-8",
    )

    settings = load_settings()

    assert settings.require_storage_uri() == "az://lake/dev"
    assert settings.require_eia_api_key().get_secret_value() == FAKE_KEY


def test_environment_overrides_dotenv(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    (tmp_path / ".env").write_text("GRIDCARBON_STORAGE_URI=az://lake/file\n", encoding="utf-8")
    monkeypatch.setenv("GRIDCARBON_STORAGE_URI", "az://lake/env")

    assert load_settings().storage_uri == "az://lake/env"


def test_unmodified_env_example_loads_with_empty_credentials(tmp_path: Path) -> None:
    shutil.copy(REPO_ROOT / ".env.example", tmp_path / ".env")

    settings = load_settings()

    assert settings.storage_uri == (tmp_path / "data" / "lake").resolve().as_uri()
    with pytest.raises(ConfigError, match="EIA_API_KEY"):
        settings.require_eia_api_key()


@pytest.mark.parametrize("value", ["./data/lake", "data/lake", "data/lake/"])
def test_relative_local_path_becomes_absolute_file_uri(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, value: str
) -> None:
    monkeypatch.setenv("GRIDCARBON_STORAGE_URI", value)

    uri = load_settings().require_storage_uri()

    assert uri.startswith("file:///")
    assert uri == (tmp_path / "data" / "lake").resolve().as_uri()


def test_absolute_local_path_becomes_file_uri(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    # Includes the drive letter on Windows, which must not be read as a URI scheme.
    path = tmp_path / "lake with space"
    monkeypatch.setenv("GRIDCARBON_STORAGE_URI", str(path))

    assert load_settings().storage_uri == path.resolve().as_uri()


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("az://lake/dev", "az://lake/dev"),
        ("az://lake/dev/", "az://lake/dev"),
        ("az://grid-carbon/env/prod", "az://grid-carbon/env/prod"),
    ],
)
def test_az_uri_is_accepted(monkeypatch: pytest.MonkeyPatch, value: str, expected: str) -> None:
    monkeypatch.setenv("GRIDCARBON_STORAGE_URI", value)

    assert load_settings().storage_uri == expected


@pytest.mark.parametrize(
    "value",
    [
        "abfss://lake@account.dfs.core.windows.net/dev",
        "ABFSS://lake/dev",
        "abfs://lake/dev",
        "s3://lake/dev",
        "https://account.blob.core.windows.net/lake",
        "file://./relative",
        "az:/lake/dev",
        "AZ://lake/dev",
        "az://",
        "az://lake",
        "az://lake/",
        "az:///dev",
        "az://Lake/dev",
        "az://la/dev",
        "az://lake--x/dev",
        "az://lake@account/dev",
        "az://lake//dev",
        "az://lake/../dev",
        "az://lake/dev?sig=abc",
        "az://lake/dev#fragment",
    ],
)
def test_invalid_storage_uri_is_rejected_naming_the_variable(
    monkeypatch: pytest.MonkeyPatch, value: str
) -> None:
    monkeypatch.setenv("GRIDCARBON_STORAGE_URI", value)

    with pytest.raises(ConfigError, match="GRIDCARBON_STORAGE_URI"):
        load_settings()


def test_abfss_error_explains_the_supported_format(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("GRIDCARBON_STORAGE_URI", "abfss://lake/dev")

    with pytest.raises(ConfigError, match=r"abfss:// is not supported, use az://"):
        load_settings()


def test_invalid_storage_uri_error_never_includes_the_value(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("GRIDCARBON_STORAGE_URI", f"az://lake/dev?sig={FAKE_KEY}")

    with pytest.raises(ConfigError) as raised:
        load_settings()

    # The full traceback too: the underlying validation error must not be chained into it.
    assert FAKE_KEY not in "".join(traceback.format_exception(raised.value))


def test_log_level_is_case_insensitive(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("GRIDCARBON_LOG_LEVEL", "debug")

    assert load_settings().log_level == "DEBUG"


def test_invalid_log_level_is_rejected_naming_the_variable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("GRIDCARBON_LOG_LEVEL", "verbose")

    with pytest.raises(ConfigError, match="GRIDCARBON_LOG_LEVEL"):
        load_settings()
