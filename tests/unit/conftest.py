"""Isolation shared by all unit tests: no real configuration, no leaked logging state."""

import logging
import os
import warnings
import zoneinfo
from collections.abc import Iterator
from pathlib import Path

import pytest
import structlog


@pytest.fixture(autouse=True)
def isolated_environment(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Hide the developer's real environment and `.env` from every test."""
    for name in list(os.environ):
        if name.upper().startswith("GRIDCARBON_") or name.upper() in (
            "AZURITE_CONNECTION_STRING",
            "EIA_API_KEY",
            "ENTSOE_API_TOKEN",
        ):
            monkeypatch.delenv(name)
    monkeypatch.chdir(tmp_path)


@pytest.fixture(autouse=True)
def no_time_zone_database(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fail any test that needs the system time-zone database (`tzdata` is not a dependency, D-34).

    Windows has no such database, so a `ZoneInfo("UTC")` made inside a library (for example by
    Arrow's `to_pylist()` on a `timestamp[us, UTC]` column) passes on Linux and fails there.
    Here every lookup fails on every platform, so the mistake shows up in CI too.
    """

    class Refuse(zoneinfo.ZoneInfo):
        def __new__(cls, key: str) -> "Refuse":
            raise zoneinfo.ZoneInfoNotFoundError(f"No time zone found with key {key}")

    monkeypatch.setattr(zoneinfo, "ZoneInfo", Refuse)


@pytest.fixture(autouse=True)
def restored_logging() -> Iterator[None]:
    """Undo whatever `configure_logging` changes globally."""
    root = logging.getLogger()
    root_level = root.level
    library_levels = {
        name: logging.getLogger(name).level for name in ("httpx", "httpcore", "azure")
    }
    structlog.contextvars.clear_contextvars()

    # catch_warnings restores `warnings.showwarning`, replaced by captureWarnings.
    with warnings.catch_warnings():
        yield
        logging.captureWarnings(False)

    # Remove only our handler: pytest adds and removes its own around each test phase.
    root.handlers = [
        handler
        for handler in root.handlers
        if not isinstance(handler.formatter, structlog.stdlib.ProcessorFormatter)
    ]
    root.setLevel(root_level)
    for name, level in library_levels.items():
        logging.getLogger(name).setLevel(level)
    structlog.contextvars.clear_contextvars()
    structlog.reset_defaults()
