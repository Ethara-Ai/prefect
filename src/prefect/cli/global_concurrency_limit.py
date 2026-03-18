"""
Global-concurrency-limit command — native cyclopts implementation.

Manage global concurrency limits.
"""

from pathlib import Path
from typing import Annotated, Optional

import cyclopts

import prefect.cli._app as _cli
from prefect.cli._utilities import (
    exit_with_error,
    exit_with_success,
    with_cli_exception_handling,
)

global_concurrency_limit_app: cyclopts.App = cyclopts.App(
    name="global-concurrency-limit",
    alias="gcl",
    help="Manage global concurrency limits.",
    version_flags=[],
    help_flags=["--help"],
)


@global_concurrency_limit_app.command(name="ls")
@with_cli_exception_handling
async def ls(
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
    """List all global concurrency limits."""
    pass


@global_concurrency_limit_app.command(name="inspect")
@with_cli_exception_handling
async def inspect(
    name: str,
    *,
    output: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--output",
            alias="-o",
            help="Specify an output format. Currently supports: json",
        ),
    ] = None,
    file_path: Annotated[
        Optional[Path],
        cyclopts.Parameter(
            "--file",
            alias="-f",
            help="Path to .json file to write the global concurrency limit output to.",
        ),
    ] = None,
):
    """Inspect a global concurrency limit."""
    pass


@global_concurrency_limit_app.command(name="delete")
@with_cli_exception_handling
async def delete(name: str):
    """Delete a global concurrency limit."""
    pass


@global_concurrency_limit_app.command(name="enable")
@with_cli_exception_handling
async def enable(name: str):
    """Enable a global concurrency limit."""
    pass


@global_concurrency_limit_app.command(name="disable")
@with_cli_exception_handling
async def disable(name: str):
    """Disable a global concurrency limit."""
    pass


@global_concurrency_limit_app.command(name="update")
@with_cli_exception_handling
async def update(
    name: str,
    *,
    enable: Annotated[
        Optional[bool],
        cyclopts.Parameter("--enable", help="Enable the global concurrency limit."),
    ] = None,
    disable: Annotated[
        Optional[bool],
        cyclopts.Parameter("--disable", help="Disable the global concurrency limit."),
    ] = None,
    limit: Annotated[
        Optional[int],
        cyclopts.Parameter(
            "--limit", alias="-l", help="The limit of the global concurrency limit."
        ),
    ] = None,
    active_slots: Annotated[
        Optional[int],
        cyclopts.Parameter("--active-slots", help="The number of active slots."),
    ] = None,
    slot_decay_per_second: Annotated[
        Optional[float],
        cyclopts.Parameter(
            "--slot-decay-per-second", help="The slot decay per second."
        ),
    ] = None,
):
    """Update a global concurrency limit."""
    pass


@global_concurrency_limit_app.command(name="create")
@with_cli_exception_handling
async def create(
    name: str,
    *,
    limit: Annotated[
        int,
        cyclopts.Parameter(
            "--limit", alias="-l", help="The limit of the global concurrency limit."
        ),
    ],
    disable: Annotated[
        Optional[bool],
        cyclopts.Parameter(
            "--disable", help="Create an inactive global concurrency limit."
        ),
    ] = None,
    active_slots: Annotated[
        Optional[int],
        cyclopts.Parameter("--active-slots", help="The number of active slots."),
    ] = 0,
    slot_decay_per_second: Annotated[
        Optional[float],
        cyclopts.Parameter(
            "--slot-decay-per-second", help="The slot decay per second."
        ),
    ] = 0.0,
):
    """Create a global concurrency limit."""
    pass
