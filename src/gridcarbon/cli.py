"""Command-line entry point: `gridcarbon <command>`.

All pipeline logic is exposed here; orchestrators only call these commands.
"""

from typing import Annotated
from uuid import uuid4

import structlog
import typer

from gridcarbon import __version__
from gridcarbon.config import ConfigError, load_settings
from gridcarbon.logging import configure_logging, run_context

app = typer.Typer(
    name="gridcarbon",
    help="Grid Carbon Lakehouse command-line interface.",
    no_args_is_help=True,
    add_completion=False,
)


def _version_callback(value: bool) -> None:
    if value:
        typer.echo(f"gridcarbon {__version__}")
        raise typer.Exit()


def _start_run(ctx: typer.Context) -> None:
    """Set up JSON logging and bind a new `run_id` until the command finishes."""
    # Defaults first, so that a configuration error is also a JSON line with a run_id.
    configure_logging()
    ctx.with_resource(run_context(run_id=uuid4().hex))
    try:
        settings = load_settings()
    except ConfigError as error:
        structlog.stdlib.get_logger(__name__).error("invalid configuration", error=str(error))
        raise typer.Exit(code=1) from None
    configure_logging(level=settings.log_level)


@app.callback()
def main(
    ctx: typer.Context,
    version: Annotated[
        bool,
        typer.Option(
            "--version",
            help="Show the version and exit.",
            callback=_version_callback,
            is_eager=True,
        ),
    ] = False,
) -> None:
    """Grid Carbon Lakehouse command-line interface."""
    _start_run(ctx)
