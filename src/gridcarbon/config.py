"""Runtime configuration from environment variables and `.env`.

No setting is mandatory at load time, so a command is never blocked by a value it
does not use. Commands ask for what they need through the `require_*` methods.
Values that are present but malformed are rejected at load time (storage URI, log
level) or when required (API keys). Error messages name the environment variable
and never include the configured value.
"""

import re
from pathlib import Path
from typing import Literal

from pydantic import Field, SecretStr, ValidationError, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

ENV_PREFIX = "GRIDCARBON_"

# Two or more characters before ":" so that Windows drive letters stay local paths.
_URI_SCHEME = re.compile(r"^(?P<scheme>[A-Za-z][A-Za-z0-9+.-]+):")
# Azure container names: 3-63 lowercase letters, digits and single inner hyphens.
_AZURE_CONTAINER = re.compile(r"(?=.{3,63}$)[a-z0-9]+(-[a-z0-9]+)*")
_AZ_URI_FORMAT = "az://<container>/<prefix>"


class ConfigError(Exception):
    """A setting is missing or invalid; the message names the environment variable."""


def normalise_storage_uri(value: str) -> str:
    """Return `az://<container>/<prefix>` or an absolute `file:///` URI (FR-5).

    A relative local path is resolved against the current working directory.
    Raises `ValueError` without echoing the value, which could carry a credential.
    """
    # Otherwise " abfss://..." or "   " would silently become a local directory.
    if not value or value != value.strip():
        raise ValueError("value is blank or has surrounding whitespace")

    match = _URI_SCHEME.match(value)
    if match is None:
        return _local_path_to_uri(value)

    scheme = match["scheme"].lower()
    if scheme == "az":
        return _validate_az_uri(value)
    if scheme in ("abfs", "abfss"):
        raise ValueError(f"{scheme}:// is not supported, use {_AZ_URI_FORMAT} (ADR-0011)")
    raise ValueError(f"unsupported URI scheme, use a local path or {_AZ_URI_FORMAT}")


def _validate_az_uri(value: str) -> str:
    if not value.startswith("az://"):
        raise ValueError(f"expected {_AZ_URI_FORMAT}")
    if "?" in value or "#" in value:
        raise ValueError("query strings and fragments (e.g. SAS tokens) are not allowed")

    container, _, prefix = value.removeprefix("az://").partition("/")
    segments = prefix.removesuffix("/").split("/")
    if not _AZURE_CONTAINER.fullmatch(container):
        raise ValueError(f"invalid container name, expected {_AZ_URI_FORMAT}")
    if any(segment in ("", ".", "..") for segment in segments):
        raise ValueError(f"missing or invalid prefix, expected {_AZ_URI_FORMAT}")
    return f"az://{container}/{'/'.join(segments)}"


def _local_path_to_uri(value: str) -> str:
    try:
        uri = Path(value).expanduser().resolve().as_uri()
    except (OSError, RuntimeError) as error:
        raise ValueError("local path cannot be resolved") from error
    if not uri.startswith("file:///"):
        raise ValueError("network (UNC) paths are not supported")
    return uri


class Settings(BaseSettings):
    """Settings read from the environment, falling back to `.env` in the working directory."""

    model_config = SettingsConfigDict(
        env_prefix=ENV_PREFIX,
        env_file=".env",
        env_file_encoding="utf-8",
        # `.env` copied from `.env.example` has empty entries: treat them as unset.
        env_ignore_empty=True,
        # `.env` also holds variables that belong to other components.
        extra="ignore",
        hide_input_in_errors=True,
    )

    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"
    storage_uri: str | None = None
    # The dbt project of the gold build; relative to the working directory (spec 005).
    dbt_project_dir: str = "dbt"
    # Where alerts go (spec 006). Holds a token: the whole URL is a secret. Unset: no alerts.
    alert_webhook_url: SecretStr | None = None
    # Source credentials keep the unprefixed names used in `.env.example`.
    eia_api_key: SecretStr | None = Field(default=None, validation_alias="EIA_API_KEY")
    entsoe_api_token: SecretStr | None = Field(default=None, validation_alias="ENTSOE_API_TOKEN")
    # Embeds the account key. Parsed by `gridcarbon.storage`, only for az:// locations.
    azurite_connection_string: SecretStr | None = Field(
        default=None, validation_alias="AZURITE_CONNECTION_STRING"
    )

    @field_validator("log_level", mode="before")
    @classmethod
    def _upper_case_log_level(cls, value: object) -> object:
        return value.upper() if isinstance(value, str) else value

    @field_validator("alert_webhook_url")
    @classmethod
    def _strip_webhook_url(cls, value: SecretStr | None) -> SecretStr | None:
        # A pasted URL easily brings a newline, which cannot be part of it. Blank is unset.
        if value is None:
            return None
        stripped = value.get_secret_value().strip()
        return SecretStr(stripped) if stripped else None

    @field_validator("storage_uri")
    @classmethod
    def _normalise_storage_uri(cls, value: str | None) -> str | None:
        return None if value is None else normalise_storage_uri(value)

    def require_storage_uri(self) -> str:
        if self.storage_uri is None:
            raise _missing(_env_var_name("storage_uri"))
        return self.storage_uri

    def require_eia_api_key(self) -> SecretStr:
        return _require_secret(self.eia_api_key, _env_var_name("eia_api_key"))

    def require_entsoe_api_token(self) -> SecretStr:
        return _require_secret(self.entsoe_api_token, _env_var_name("entsoe_api_token"))

    def require_azurite_connection_string(self) -> SecretStr:
        return _require_secret(
            self.azurite_connection_string, _env_var_name("azurite_connection_string")
        )


def load_settings() -> Settings:
    """Load settings, reporting invalid values as `ConfigError`."""
    try:
        return Settings()
    except ValidationError as error:
        problems = "; ".join(
            f"{_env_var_name(str(detail['loc'][0]))}: {detail['msg']}"
            for detail in error.errors(include_input=False, include_url=False)
        )
        # `from None`: the original error holds the raw input values.
        raise ConfigError(f"Invalid configuration: {problems}") from None


def _env_var_name(field: str) -> str:
    """Map a field name (or its alias, as pydantic reports it) to the environment variable."""
    info = Settings.model_fields.get(field)
    if info is None:
        return field
    if isinstance(info.validation_alias, str):
        return info.validation_alias
    return f"{ENV_PREFIX}{field.upper()}"


def _missing(variable: str) -> ConfigError:
    return ConfigError(f"Missing required setting: set {variable} in the environment or .env")


def _require_secret(secret: SecretStr | None, variable: str) -> SecretStr:
    if secret is None or not secret.get_secret_value().strip():
        raise _missing(variable)
    if any(char.isspace() or not char.isprintable() for char in secret.get_secret_value()):
        raise ConfigError(f"Invalid setting: {variable} contains whitespace or control characters")
    return secret
