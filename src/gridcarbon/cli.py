"""Command-line entry point: `gridcarbon <command>`.

All pipeline logic is exposed here; orchestrators only call these commands.
"""

from typing import Annotated
from uuid import uuid4

import httpx
import structlog
import typer

from gridcarbon import __version__
from gridcarbon.config import ConfigError, Settings, load_settings
from gridcarbon.logging import configure_logging, run_context
from gridcarbon.sources import credentials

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
    """Set up JSON logging, bind a new `run_id` and store the settings in `ctx.obj`."""
    # Defaults first, so that a configuration error is also a JSON line with a run_id.
    configure_logging()
    ctx.with_resource(run_context(run_id=uuid4().hex))
    try:
        settings = load_settings()
    except ConfigError as error:
        structlog.stdlib.get_logger(__name__).error("invalid configuration", error=str(error))
        raise typer.Exit(code=1) from None
    configure_logging(level=settings.log_level)
    ctx.obj = settings


def _settings(ctx: typer.Context) -> Settings:
    if not isinstance(ctx.obj, Settings):
        raise RuntimeError("settings were not loaded by the app callback")
    return ctx.obj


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


@app.command("check-credentials")
def check_credentials(ctx: typer.Context) -> None:
    """Make one authenticated request per source and print OK or FAIL for each.

    Exits 1 if any source fails or has no key configured.
    """
    settings = _settings(ctx)
    secrets = credentials.configured_secrets(settings)
    log = structlog.stdlib.get_logger(__name__)
    all_ok = True
    with httpx.Client(timeout=credentials.TIMEOUT_SECONDS) as client:
        for check in credentials.SOURCE_CHECKS:
            with structlog.contextvars.bound_contextvars(source=str(check.source)):
                result = credentials.check_source(check, settings, client)
                log.info(
                    "credentials checked",
                    status=str(result.status),
                    reason=credentials.mask(result.reason, secrets),
                )
            typer.echo(credentials.mask(credentials.format_result(check, result), secrets))
            all_ok = all_ok and result.ok
    if not all_ok:
        raise typer.Exit(code=1)
