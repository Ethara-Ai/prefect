"""Manage Prefect Cloud assets."""

from __future__ import annotations

from typing import Annotated

import cyclopts
from rich.table import Table

import prefect.cli._app as _cli
from prefect.cli._cloud_utils import confirm_logged_in
from prefect.cli._utilities import (
    exit_with_error,
    exit_with_success,
    with_cli_exception_handling,
)

asset_app: cyclopts.App = cyclopts.App(
    name="asset",
    alias="assets",
    help="Manage Prefect Cloud assets.",
    version_flags=[],
    help_flags=["--help"],
)


@asset_app.command(name="ls")
@with_cli_exception_handling
async def asset_ls(
    *,
    prefix: Annotated[
        str | None,
        cyclopts.Parameter("--prefix", alias="-p", help="Filter assets by key prefix"),
    ] = None,
    search: Annotated[
        str | None,
        cyclopts.Parameter(
            "--search", alias="-s", help="Filter assets by key substring"
        ),
    ] = None,
    limit: Annotated[
        int,
        cyclopts.Parameter(
            "--limit",
            alias="-l",
            help="Maximum number of assets to return (default 50, max 200)",
        ),
    ] = 50,
    output: Annotated[
        str | None,
        cyclopts.Parameter(
            "--output", alias="-o", help="Output format. Supports: json"
        ),
    ] = None,
):
    """List assets in the current workspace."""
    pass


@asset_app.command(name="delete")
@with_cli_exception_handling
async def asset_delete(
    key: Annotated[str, cyclopts.Parameter(help="The key of the asset to delete")],
    *,
    force: Annotated[
        bool,
        cyclopts.Parameter(
            "--force", alias="-f", negative="", help="Skip confirmation prompt"
        ),
    ] = False,
):
    """Delete an asset by its key.

    The key should be the full asset URI (e.g., 's3://bucket/data.csv').
    """
    pass
