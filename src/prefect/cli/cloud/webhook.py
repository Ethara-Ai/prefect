"""Manage Prefect Cloud Webhooks."""

from __future__ import annotations

from typing import Annotated
from uuid import UUID

import cyclopts
import orjson

import prefect.cli._app as _cli
from prefect.cli._cloud_utils import (
    confirm_logged_in,
    render_webhooks_into_table,
)
from prefect.cli._utilities import (
    exit_with_error,
    with_cli_exception_handling,
)

webhook_app: cyclopts.App = cyclopts.App(
    name="webhook",
    alias="webhooks",
    help="Manage Prefect Cloud Webhooks.",
    version_flags=[],
    help_flags=["--help"],
)


@webhook_app.command(name="ls")
@with_cli_exception_handling
async def webhook_ls(
    *,
    output: Annotated[
        str | None,
        cyclopts.Parameter(
            "--output",
            alias="-o",
            help="Specify an output format. Currently supports: json",
        ),
    ] = None,
):
    """Fetch and list all webhooks in your workspace."""
    pass


@webhook_app.command(name="get")
@with_cli_exception_handling
async def webhook_get(
    webhook_id: Annotated[UUID, cyclopts.Parameter(help="The webhook ID to retrieve.")],
    *,
    output: Annotated[
        str | None,
        cyclopts.Parameter(
            "--output",
            alias="-o",
            help="Specify an output format. Currently supports: json",
        ),
    ] = None,
):
    """Retrieve a webhook by ID."""
    pass


@webhook_app.command(name="create")
@with_cli_exception_handling
async def webhook_create(
    webhook_name: Annotated[str, cyclopts.Parameter(help="The name of the webhook.")],
    *,
    description: Annotated[
        str,
        cyclopts.Parameter(
            "--description", alias="-d", help="Description of the webhook"
        ),
    ] = "",
    template: Annotated[
        str | None,
        cyclopts.Parameter("--template", alias="-t", help="Jinja2 template expression"),
    ] = None,
):
    """Create a new Cloud webhook."""
    pass


@webhook_app.command(name="rotate")
@with_cli_exception_handling
async def webhook_rotate(
    webhook_id: Annotated[UUID, cyclopts.Parameter(help="The webhook ID to rotate.")],
):
    """Rotate url for an existing Cloud webhook, in case it has been compromised."""
    pass


@webhook_app.command(name="toggle")
@with_cli_exception_handling
async def webhook_toggle(
    webhook_id: Annotated[UUID, cyclopts.Parameter(help="The webhook ID to toggle.")],
):
    """Toggle the enabled status of an existing Cloud webhook."""
    pass


@webhook_app.command(name="update")
@with_cli_exception_handling
async def webhook_update(
    webhook_id: Annotated[UUID, cyclopts.Parameter(help="The webhook ID to update.")],
    *,
    webhook_name: Annotated[
        str | None,
        cyclopts.Parameter("--name", alias="-n", help="Webhook name"),
    ] = None,
    description: Annotated[
        str | None,
        cyclopts.Parameter(
            "--description", alias="-d", help="Description of the webhook"
        ),
    ] = None,
    template: Annotated[
        str | None,
        cyclopts.Parameter("--template", alias="-t", help="Jinja2 template expression"),
    ] = None,
):
    """Partially update an existing Cloud webhook."""
    pass


@webhook_app.command(name="delete")
@with_cli_exception_handling
async def webhook_delete(
    webhook_id: Annotated[UUID, cyclopts.Parameter(help="The webhook ID to delete.")],
):
    """Delete an existing Cloud webhook."""
    pass
