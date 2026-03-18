"""
Automation command — native cyclopts implementation.

Manage automations.
"""

import asyncio
from pathlib import Path
from typing import Annotated, Optional
from uuid import UUID

import cyclopts

import prefect.cli._app as _cli
from prefect.cli._utilities import (
    exit_with_error,
    exit_with_success,
    with_cli_exception_handling,
)

automation_app: cyclopts.App = cyclopts.App(
    name="automation",
    alias="automations",
    help="Manage automations.",
    version_flags=[],
    help_flags=["--help"],
)


@automation_app.command(name="ls")
@with_cli_exception_handling
async def ls():
    """List all automations."""
    pass


@automation_app.command(name="inspect")
@with_cli_exception_handling
async def inspect(
    name: Annotated[Optional[str], cyclopts.Parameter(show=False)] = None,
    *,
    id: Annotated[
        Optional[str],
        cyclopts.Parameter("--id", help="An automation's id"),
    ] = None,
    yaml: Annotated[
        bool,
        cyclopts.Parameter("--yaml", help="Output as YAML"),
    ] = False,
    json: Annotated[
        bool,
        cyclopts.Parameter("--json", help="Output as JSON"),
    ] = False,
    output: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--output",
            alias="-o",
            help="Specify an output format. Currently supports: json, yaml",
        ),
    ] = None,
):
    """Inspect an automation."""
    pass


@automation_app.command(name="resume", alias="enable")
@with_cli_exception_handling
async def resume(
    name: Annotated[Optional[str], cyclopts.Parameter(show=False)] = None,
    *,
    id: Annotated[
        Optional[str],
        cyclopts.Parameter("--id", help="An automation's id"),
    ] = None,
):
    """Resume an automation."""
    pass


@automation_app.command(name="pause", alias="disable")
@with_cli_exception_handling
async def pause(
    name: Annotated[Optional[str], cyclopts.Parameter(show=False)] = None,
    *,
    id: Annotated[
        Optional[str],
        cyclopts.Parameter("--id", help="An automation's id"),
    ] = None,
):
    """Pause an automation."""
    pass


@automation_app.command(name="delete")
@with_cli_exception_handling
async def delete(
    name: Annotated[Optional[str], cyclopts.Parameter(show=False)] = None,
    *,
    id: Annotated[
        Optional[str],
        cyclopts.Parameter("--id", help="An automation's id"),
    ] = None,
    all: Annotated[
        bool,
        cyclopts.Parameter("--all", help="Delete all automations"),
    ] = False,
):
    """Delete an automation."""
    pass


@automation_app.command(name="create")
@with_cli_exception_handling
async def create(
    *,
    from_file: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--from-file",
            alias="-f",
            help="Path to YAML or JSON file containing automation(s)",
        ),
    ] = None,
    from_json: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--from-json",
            alias="-j",
            help="JSON string containing automation(s)",
        ),
    ] = None,
):
    """Create one or more automations from a file or JSON string."""
    pass


@automation_app.command(name="update")
@with_cli_exception_handling
async def update(
    *,
    id: Annotated[
        str,
        cyclopts.Parameter("--id", help="The ID of the automation to update"),
    ],
    from_file: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--from-file",
            alias="-f",
            help="Path to YAML or JSON file containing the updated automation",
        ),
    ] = None,
    from_json: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--from-json",
            alias="-j",
            help="JSON string containing the updated automation",
        ),
    ] = None,
):
    """Update an existing automation from a file or JSON string."""
    pass
