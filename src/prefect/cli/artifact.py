"""
Artifact command — native cyclopts implementation.

Inspect and delete artifacts.
"""

from typing import Annotated, Optional
from uuid import UUID

import cyclopts

import prefect.cli._app as _cli
from prefect.cli._utilities import (
    exit_with_error,
    exit_with_success,
    with_cli_exception_handling,
)

artifact_app: cyclopts.App = cyclopts.App(
    name="artifact",
    help="Inspect and delete artifacts.",
    version_flags=[],
    help_flags=["--help"],
)


@artifact_app.command(name="ls")
@with_cli_exception_handling
async def list_artifacts(
    *,
    limit: Annotated[
        int,
        cyclopts.Parameter(
            "--limit", help="The maximum number of artifacts to return."
        ),
    ] = 100,
    all: Annotated[
        bool,
        cyclopts.Parameter(
            "--all",
            alias="-a",
            help="Whether or not to only return the latest version of each artifact.",
        ),
    ] = False,
    output: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--output",
            alias="-o",
            help="Specify an output format. Currently supports: json",
        ),
    ] = None,
):
    """List artifacts."""
    pass


@artifact_app.command(name="inspect")
@with_cli_exception_handling
async def inspect(
    key: str,
    *,
    limit: Annotated[
        int,
        cyclopts.Parameter(
            "--limit", help="The maximum number of artifacts to return."
        ),
    ] = 10,
    output: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--output",
            alias="-o",
            help="Specify an output format. Currently supports: json",
        ),
    ] = None,
):
    """View details about an artifact."""
    pass


@artifact_app.command(name="delete")
@with_cli_exception_handling
async def delete(
    key: Annotated[
        Optional[str],
        cyclopts.Parameter(help="The key of the artifact to delete."),
    ] = None,
    *,
    artifact_id: Annotated[
        Optional[UUID],
        cyclopts.Parameter("--id", help="The ID of the artifact to delete."),
    ] = None,
):
    """Delete an artifact."""
    pass
