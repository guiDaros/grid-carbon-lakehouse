import re
from importlib.metadata import version

from typer.testing import CliRunner

from gridcarbon import __version__
from gridcarbon.cli import app

runner = CliRunner()

ANSI_ESCAPE = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")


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
