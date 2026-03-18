"""
Concurrency-limit command — native cyclopts implementation.

Manage task-level concurrency limits.
"""

import textwrap
from typing import Annotated, Optional

import cyclopts
from rich.console import Group
from rich.panel import Panel
from rich.pretty import Pretty
from rich.table import Table

import prefect.cli._app as _cli
from prefect.cli._utilities import (
    exit_with_error,
    exit_with_success,
    with_cli_exception_handling,
)

concurrency_limit_app: cyclopts.App = cyclopts.App(
    name="concurrency-limit",
    alias="concurrency-limits",
    help="Manage task-level concurrency limits.",
    version_flags=[],
    help_flags=["--help"],
)


@concurrency_limit_app.command()
@with_cli_exception_handling
async def create(tag: str, concurrency_limit: int):
    """Create a concurrency limit against a tag."""
    pass


@concurrency_limit_app.command()
@with_cli_exception_handling
async def inspect(
    tag: str,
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
    """View details about a concurrency limit."""
    pass


@concurrency_limit_app.command()
@with_cli_exception_handling
async def ls(
    *,
    limit: Annotated[
        int,
        cyclopts.Parameter("--limit", help="Maximum number of limits to list."),
    ] = 15,
    offset: Annotated[
        int,
        cyclopts.Parameter("--offset", help="Offset for pagination."),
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
    """View all concurrency limits."""
    pass


@concurrency_limit_app.command()
@with_cli_exception_handling
async def reset(tag: str):
    """Resets the concurrency limit slots set on the specified tag."""
    pass


@concurrency_limit_app.command()
@with_cli_exception_handling
async def delete(tag: str):
    """Delete the concurrency limit set on the specified tag."""
    pass
