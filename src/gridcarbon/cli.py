"""Command-line entry point: `gridcarbon <command>`.

All pipeline logic is exposed here; orchestrators only call these commands.
"""

from collections.abc import Callable
from dataclasses import dataclass
from typing import Annotated
from uuid import uuid4

import httpx
import structlog
import typer

from gridcarbon import __version__
from gridcarbon.config import ConfigError, Settings, load_settings
from gridcarbon.gold.publish import error_fields as publish_error_fields
from gridcarbon.gold.publish import publish_gold
from gridcarbon.logging import configure_logging, run_context
from gridcarbon.sources import credentials
from gridcarbon.sources.eia.ingest import error_fields, run_ingest
from gridcarbon.sources.entsoe.ingest import error_fields as entsoe_error_fields
from gridcarbon.sources.entsoe.ingest import run_ingest as run_entsoe_ingest
from gridcarbon.sources.openmeteo.ingest import error_fields as openmeteo_error_fields
from gridcarbon.sources.openmeteo.ingest import run_ingest as run_openmeteo_ingest
from gridcarbon.windows import TimeWindow, WindowError, parse_window

app = typer.Typer(
    name="gridcarbon",
    help="Grid Carbon Lakehouse command-line interface.",
    no_args_is_help=True,
    add_completion=False,
)
ingest_app = typer.Typer(help="Ingest one source into bronze and silver.", no_args_is_help=True)
app.add_typer(ingest_app, name="ingest")
publish_app = typer.Typer(help="Publish computed tables.", no_args_is_help=True)
app.add_typer(publish_app, name="publish")


@dataclass(frozen=True)
class AppState:
    """What the app callback hands to the commands through `ctx.obj`."""

    settings: Settings
    run_id: str


def _version_callback(value: bool) -> None:
    if value:
        typer.echo(f"gridcarbon {__version__}")
        raise typer.Exit()


def _start_run(ctx: typer.Context) -> None:
    """Set up JSON logging, bind a new `run_id` and store the `AppState` in `ctx.obj`."""
    # Defaults first, so that a configuration error is also a JSON line with a run_id.
    configure_logging()
    run_id = uuid4().hex
    ctx.with_resource(run_context(run_id=run_id))
    try:
        settings = load_settings()
    except ConfigError as error:
        structlog.stdlib.get_logger(__name__).error("invalid configuration", error=str(error))
        raise typer.Exit(code=1) from None
    configure_logging(level=settings.log_level)
    ctx.obj = AppState(settings, run_id)


def _state(ctx: typer.Context) -> AppState:
    if not isinstance(ctx.obj, AppState):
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
    settings = _state(ctx).settings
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


def _requested_window(start: str | None, end: str | None) -> TimeWindow | None:
    """`None` for a regular run. `--start` and `--end` go together (FR-2)."""
    if start is None and end is None:
        return None
    if start is None or end is None:
        raise WindowError("--start and --end must be given together, or neither")
    return parse_window(start, end)


StartOption = Annotated[
    str | None,
    typer.Option("--start", help="Backfill from this UTC hour, inclusive, e.g. 2026-01-01T00:00Z."),
]
EndOption = Annotated[
    str | None, typer.Option("--end", help="Backfill up to this UTC hour, exclusive.")
]


def _run_command(
    name: str,
    source: str,
    start: str | None,
    end: str | None,
    run: Callable[[TimeWindow | None], None],
    fields: Callable[[BaseException], dict[str, object]],
) -> None:
    """Parse the window, call `run` and map every outcome to an exit code (0, 1 or 130).

    `run` is looked up by the caller at call time. Everything below `BaseException` is caught
    too, so that no traceback, which could quote a request URL with the secret, bypasses
    redaction (NFR-3); the run has already marked itself failed. Only `fields(error)` is logged.
    """
    log = structlog.stdlib.get_logger(__name__)
    try:
        with structlog.contextvars.bound_contextvars(source=source):
            run(_requested_window(start, end))
    except SystemExit:
        raise
    except KeyboardInterrupt:
        log.error(f"{name} interrupted", source=source)
        raise typer.Exit(code=130) from None
    except BaseException as error:
        # E.g. a pyo3 `PanicException`.
        log.error(f"{name} failed", source=source, **fields(error))
        raise typer.Exit(code=1) from None


@ingest_app.command("eia")
def ingest_eia(ctx: typer.Context, start: StartOption = None, end: EndOption = None) -> None:
    """Ingest hourly EIA grid data: a regular run, or a backfill with --start and --end.

    Exits 0 on success, 1 on any failure, 130 if interrupted and 2 on a usage error.
    """
    state = _state(ctx)
    _run_command(
        "ingest eia",
        "eia",
        start,
        end,
        lambda requested: run_ingest(
            state.settings.require_storage_uri(),
            state.settings,
            state.settings.require_eia_api_key(),
            run_id=state.run_id,
            requested=requested,
        ),
        error_fields,
    )


@ingest_app.command("entsoe")
def ingest_entsoe(ctx: typer.Context, start: StartOption = None, end: EndOption = None) -> None:
    """Ingest ENTSO-E load, generation and day-ahead prices: regular run, or --start and --end.

    A regular run fails if a (dataset, zone) has no data over its whole window; a backfill warns.
    Exits 0 on success, 1 on any failure, 130 if interrupted and 2 on a usage error.
    """
    state = _state(ctx)
    _run_command(
        "ingest entsoe",
        "entsoe",
        start,
        end,
        lambda requested: run_entsoe_ingest(
            state.settings.require_storage_uri(),
            state.settings,
            state.settings.require_entsoe_api_token(),
            run_id=state.run_id,
            requested=requested,
        ),
        entsoe_error_fields,
    )


@ingest_app.command("openmeteo")
def ingest_openmeteo(ctx: typer.Context, start: StartOption = None, end: EndOption = None) -> None:
    """Ingest hourly Open-Meteo weather (no API key): regular run, or --start and --end.

    A regular run fails if a zone has no data over its whole window; a backfill warns.
    A backfill --start before 2022-01-01 is rejected.
    Exits 0 on success, 1 on any failure, 130 if interrupted and 2 on a usage error.
    """
    state = _state(ctx)
    _run_command(
        "ingest openmeteo",
        "openmeteo",
        start,
        end,
        lambda requested: run_openmeteo_ingest(
            state.settings.require_storage_uri(),
            state.settings,
            run_id=state.run_id,
            requested=requested,
        ),
        openmeteo_error_fields,
    )


@publish_app.command("gold")
def publish_gold_command(
    ctx: typer.Context, start: StartOption = None, end: EndOption = None
) -> None:
    """Build the gold tables with dbt and publish them: every hour, or --start and --end.

    Nothing is written to gold unless `dbt build` succeeds. --start and --end select the hours
    published; the build always reads all of silver.
    Exits 0 on success, 1 on any failure, 130 if interrupted and 2 on a usage error.
    """
    state = _state(ctx)

    def publish(requested: TimeWindow | None) -> None:
        if requested is not None:
            # Held until the command ends, so that its failure line carries the window too.
            ctx.with_resource(
                run_context(
                    run_id=state.run_id, window_start=requested.start, window_end=requested.end
                )
            )
        publish_gold(
            state.settings.require_storage_uri(),
            state.settings,
            run_id=state.run_id,
            requested=requested,
        )

    _run_command("publish gold", "gold", start, end, publish, publish_error_fields)
