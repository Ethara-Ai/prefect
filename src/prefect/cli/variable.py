"""
Variable command — native cyclopts implementation.

Manage Prefect variables.
"""

import json
from typing import Annotated, Any, Optional, Union

import cyclopts

import prefect.cli._app as _cli
from prefect.cli._utilities import (
    exit_with_error,
    exit_with_success,
    with_cli_exception_handling,
)

variable_app: cyclopts.App = cyclopts.App(
    name="variable",
    help="Manage variables.",
    version_flags=[],
    help_flags=["--help"],
)


def _parse_value(
    value: str,
) -> Union[str, int, float, bool, None, dict[str, Any], list[str]]:
    pass


@variable_app.command(name="ls")
@with_cli_exception_handling
async def list_variables(
    *,
    limit: Annotated[
        int,
        cyclopts.Parameter(
            "--limit", help="The maximum number of variables to return."
        ),
    ] = 100,
    output: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--output",
            alias="-o",
            help="Specify an output format. Currently supports: json",
        ),
    ] = None,
):
    """List variables."""
    pass


@variable_app.command(name="inspect")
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
):
    """View details about a variable."""
    pass


@variable_app.command(name="get")
@with_cli_exception_handling
async def get(name: str):
    """Get a variable's value."""
    pass


@variable_app.command(name="set")
@with_cli_exception_handling
async def _set(
    name: str,
    value: str,
    *,
    overwrite: Annotated[
        bool,
        cyclopts.Parameter(
            "--overwrite", help="Overwrite the variable if it already exists."
        ),
    ] = False,
    tag: Annotated[
        Optional[list[str]],
        cyclopts.Parameter("--tag", help="Tag to associate with the variable."),
    ] = None,
):
    """Set a variable.

    If the variable already exists, use `--overwrite` to update it.
    """
    pass


@variable_app.command(name="unset")
@with_cli_exception_handling
async def unset(name: str):
    """Unset a variable."""
    pass


# Alias: ``prefect variable delete`` → ``prefect variable unset``
variable_app.command(unset, name="delete")
