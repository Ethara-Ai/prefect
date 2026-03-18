"""
Events command — native cyclopts implementation.

Stream and emit events.
"""

import json
from typing import Annotated, Optional

import cyclopts

import prefect.cli._app as _cli
from prefect.cli._utilities import (
    exit_with_error,
    with_cli_exception_handling,
)
from prefect.events.clients import get_events_client

events_app: cyclopts.App = cyclopts.App(
    name="events",
    alias="event",
    help="Stream events.",
    version_flags=[],
    help_flags=["--help"],
)


@events_app.command()
@with_cli_exception_handling
async def stream(
    *,
    format: Annotated[
        str,
        cyclopts.Parameter("--format", help="Output format (json or text)"),
    ] = "json",
    output_file: Annotated[
        Optional[str],
        cyclopts.Parameter("--output-file", help="File to write events to"),
    ] = None,
    account: Annotated[
        bool,
        cyclopts.Parameter(
            "--account",
            help="Stream events for entire account, including audit logs",
        ),
    ] = False,
    run_once: Annotated[
        bool,
        cyclopts.Parameter("--run-once", help="Stream only one event"),
    ] = False,
):
    """Subscribe to the event stream, printing each event as it is received."""
    pass


@events_app.command()
@with_cli_exception_handling
async def emit(
    event: str,
    *,
    resource: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--resource",
            alias="-r",
            help="Resource specification as 'key=value' or JSON. Can be used multiple times.",
        ),
    ] = None,
    resource_id: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--resource-id",
            help="The resource ID (shorthand for --resource prefect.resource.id=<id>)",
        ),
    ] = None,
    related: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--related",
            help="Related resources as JSON string",
        ),
    ] = None,
    payload: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--payload",
            alias="-p",
            help="Event payload as JSON string",
        ),
    ] = None,
):
    """Emit a single event to Prefect."""
    pass
