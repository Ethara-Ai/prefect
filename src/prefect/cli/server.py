"""
Server command — native cyclopts implementation.

Start and manage the Prefect server.
"""

import asyncio
import inspect
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Annotated, Any, Optional

import cyclopts
import orjson
from rich.table import Table
from rich.text import Text

import prefect.cli._app as _cli
from prefect.cli._utilities import (
    exit_with_error,
    exit_with_success,
    with_cli_exception_handling,
)

server_app: cyclopts.App = cyclopts.App(
    name="server",
    help="Start a Prefect server instance and interact with the database.",
)
database_app: cyclopts.App = cyclopts.App(
    name="database", help="Interact with the database."
)
services_app: cyclopts.App = cyclopts.App(
    name="services", help="Interact with server loop services."
)

_monotonic = time.monotonic
server_app.command(database_app)
server_app.command(services_app)


@server_app.command()
@with_cli_exception_handling
def start(
    *,
    host: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--host", help="Server host address. [from PREFECT_SERVER_API_HOST]"
        ),
    ] = None,
    port: Annotated[
        Optional[int],
        cyclopts.Parameter(
            "--port", help="Server port. [from PREFECT_SERVER_API_PORT]"
        ),
    ] = None,
    keep_alive_timeout: Annotated[
        Optional[int],
        cyclopts.Parameter(
            "--keep-alive-timeout",
            help="Keep-alive timeout seconds. [from PREFECT_SERVER_API_KEEPALIVE_TIMEOUT]",
        ),
    ] = None,
    log_level: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--log-level",
            help="Server logging level. [from PREFECT_SERVER_LOGGING_LEVEL]",
        ),
    ] = None,
    scheduler: Annotated[
        Optional[bool],
        cyclopts.Parameter(
            "--scheduler",
            help="Enable scheduler. [from PREFECT_API_SERVICES_SCHEDULER_ENABLED]",
        ),
    ] = None,
    analytics: Annotated[
        bool,
        cyclopts.Parameter(
            "--analytics-on",
            negative="--analytics-off",
            help="Toggle analytics. [from PREFECT_SERVER_ANALYTICS_ENABLED]",
        ),
    ] = True,
    late_runs: Annotated[
        Optional[bool],
        cyclopts.Parameter(
            "--late-runs",
            help="Enable late runs. [from PREFECT_API_SERVICES_LATE_RUNS_ENABLED]",
        ),
    ] = None,
    ui: Annotated[
        Optional[bool],
        cyclopts.Parameter("--ui", help="Enable the UI. [from PREFECT_UI_ENABLED]"),
    ] = None,
    no_services: Annotated[
        bool,
        cyclopts.Parameter(
            "--no-services", negative="", help="Only run the webserver API and UI."
        ),
    ] = False,
    background: Annotated[
        bool,
        cyclopts.Parameter("--background", alias="-b", help="Run in the background."),
    ] = False,
    workers: Annotated[
        int,
        cyclopts.Parameter("--workers", help="Number of worker processes."),
    ] = 1,
):
    """Start a Prefect server instance."""
    pass


@server_app.command()
@with_cli_exception_handling
async def status(
    *,
    wait: Annotated[
        bool,
        cyclopts.Parameter(
            "--wait",
            help="Wait for the server to become available before returning.",
        ),
    ] = False,
    timeout: Annotated[
        int,
        cyclopts.Parameter(
            "--timeout",
            alias="-t",
            help=(
                "Maximum number of seconds to wait when using --wait. "
                "A value of 0 means wait indefinitely."
            ),
        ),
    ] = 0,
    output: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--output",
            alias="-o",
            help="Specify an output format. Currently supports: json",
        ),
    ] = None,
):
    """Check the status of the Prefect server."""
    pass


@server_app.command()
@with_cli_exception_handling
async def stop():
    """Stop a Prefect server instance running in the background."""
    pass


# --- database subcommands ---


@database_app.command()
@with_cli_exception_handling
async def reset(
    *,
    yes: Annotated[
        bool, cyclopts.Parameter("--yes", alias="-y", help="Skip confirmation.")
    ] = False,
):
    """Drop and recreate all Prefect database tables."""
    pass


@database_app.command()
@with_cli_exception_handling
async def upgrade(
    *,
    yes: Annotated[
        bool, cyclopts.Parameter("--yes", alias="-y", help="Skip confirmation.")
    ] = False,
    revision: Annotated[
        str,
        cyclopts.Parameter(
            "--revision", alias="-r", help="Alembic revision (default: head)."
        ),
    ] = "head",
    dry_run: Annotated[
        bool,
        cyclopts.Parameter("--dry-run", help="Show migrations without applying."),
    ] = False,
):
    """Upgrade the Prefect database."""
    pass


@database_app.command()
@with_cli_exception_handling
async def downgrade(
    *,
    yes: Annotated[
        bool, cyclopts.Parameter("--yes", alias="-y", help="Skip confirmation.")
    ] = False,
    revision: Annotated[
        str,
        cyclopts.Parameter(
            "--revision", alias="-r", help="Alembic revision (default: -1)."
        ),
    ] = "-1",
    dry_run: Annotated[
        bool,
        cyclopts.Parameter("--dry-run", help="Show migrations without applying."),
    ] = False,
):
    """Downgrade the Prefect database."""
    pass


@database_app.command()
@with_cli_exception_handling
async def revision(
    *,
    message: Annotated[
        Optional[str],
        cyclopts.Parameter("--message", alias="-m", help="Migration message."),
    ] = None,
    autogenerate: Annotated[
        bool,
        cyclopts.Parameter("--autogenerate", help="Auto-generate from models."),
    ] = False,
):
    """Create a new migration for the Prefect database."""
    pass


@database_app.command()
@with_cli_exception_handling
async def stamp(revision: str):
    """Stamp the revision table with the given revision; don't run any migrations."""
    pass


# --- services subcommands ---


@services_app.command(name="ls", alias="list")
@with_cli_exception_handling
def list_services(
    *,
    output: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--output",
            alias="-o",
            help="Specify an output format. Currently supports: json",
        ),
    ] = None,
):
    """List all available services and their status."""
    pass


@services_app.command(name="start", alias="enable")
@with_cli_exception_handling
def start_services(
    *,
    background: Annotated[
        bool,
        cyclopts.Parameter(
            "--background", alias="-b", help="Run the services in the background."
        ),
    ] = False,
):
    """Start all enabled Prefect services in one process."""
    pass


@services_app.command(name="stop", alias="disable")
@with_cli_exception_handling
async def stop_services():
    """Stop any background Prefect services that were started."""
    pass


# Hidden manager command (used by --background)
_manager_app = cyclopts.App(
    name="manager", help="Internal entrypoint for background services.", show=False
)
services_app.command(_manager_app)


@_manager_app.default
@with_cli_exception_handling
def run_manager_process():
    """Internal entrypoint for background services."""
    pass
