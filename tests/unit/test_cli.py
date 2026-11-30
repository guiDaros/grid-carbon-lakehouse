import json
import logging
import re
from collections.abc import Callable
from importlib.metadata import version

import pytest
import structlog
from typer.testing import CliRunner

from gridcarbon import __version__
from gridcarbon.cli import app

runner = CliRunner()

ANSI_ESCAPE = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")


@pytest.fixture
def add_probe_command(monkeypatch: pytest.MonkeyPatch) -> Callable[[Callable[[], None]], None]:
    """Register a temporary `probe` command; the real app is restored after the test."""
    monkeypatch.setattr(app, "registered_commands", list(app.registered_commands))

    def add(function: Callable[[], None]) -> None:
        app.command("probe")(function)

    return add


def log_from_both_libraries() -> None:
    structlog.stdlib.get_logger("gridcarbon.probe").info("from structlog")
    logging.getLogger("third.party").warning("from stdlib")


def test_version_matches_package_metadata() -> None:
    assert __version__ == version("gridcarbon")


def test_version_flag_prints_version_and_exits_zero() -> None:
    result = runner.invoke(app, ["--version"])

    assert result.exit_code == 0
    assert result.output.strip() == f"gridcarbon {__version__}"


def test_help_exits_zero() -> None:
    # Typer forces Rich terminal mode on GitHub Actions (and with FORCE_COLOR), even
    # without a TTY. The resulting ANSI codes split "--version", so ask for plain
    # output and strip any escapes that are still emitted.
    result = runner.invoke(app, ["--help"], env={"NO_COLOR": "1", "TERM": "dumb", "COLUMNS": "120"})

    assert result.exit_code == 0
    assert "--version" in ANSI_ESCAPE.sub("", result.output)


def test_every_command_log_line_carries_the_same_run_id(
    add_probe_command: Callable[[Callable[[], None]], None],
) -> None:
    add_probe_command(log_from_both_libraries)

    result = runner.invoke(app, ["probe"])

    assert result.exit_code == 0
    assert result.stdout == ""
    first, second = [json.loads(line) for line in result.stderr.splitlines()]
    assert first["run_id"]
    assert first["run_id"] == second["run_id"]


def test_each_invocation_gets_a_new_run_id(
    add_probe_command: Callable[[Callable[[], None]], None],
) -> None:
    add_probe_command(log_from_both_libraries)

    first, second = [
        json.loads(runner.invoke(app, ["probe"]).stderr.splitlines()[0]) for _ in range(2)
    ]

    assert first["run_id"] != second["run_id"]


def test_run_context_is_released_when_a_command_fails(
    add_probe_command: Callable[[Callable[[], None]], None],
) -> None:
    def fail() -> None:
        raise RuntimeError("boom")

    add_probe_command(fail)

    result = runner.invoke(app, ["probe"])

    assert isinstance(result.exception, RuntimeError)
    assert "run_id" not in structlog.contextvars.get_contextvars()


def test_command_uses_the_configured_log_level(
    add_probe_command: Callable[[Callable[[], None]], None], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GRIDCARBON_LOG_LEVEL", "WARNING")
    add_probe_command(log_from_both_libraries)

    result = runner.invoke(app, ["probe"])

    (line,) = result.stderr.splitlines()
    assert json.loads(line)["event"] == "from stdlib"


def test_invalid_configuration_is_logged_with_run_id_and_stops_the_command(
    add_probe_command: Callable[[Callable[[], None]], None], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GRIDCARBON_STORAGE_URI", "abfss://lake/dev")
    add_probe_command(log_from_both_libraries)

    result = runner.invoke(app, ["probe"])

    assert result.exit_code == 1
    (line,) = [json.loads(line) for line in result.stderr.splitlines()]
    assert line["event"] == "invalid configuration"
    assert "GRIDCARBON_STORAGE_URI" in line["error"]
    assert line["run_id"]
