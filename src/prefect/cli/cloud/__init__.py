"""
Cloud command — authenticate and interact with Prefect Cloud.
"""

from __future__ import annotations

import os
from typing import TYPE_CHECKING, Annotated

import cyclopts
import orjson

import prefect.cli._app as _cli
from prefect.cli._cloud_utils import (
    check_key_is_valid_for_login,
    confirm_logged_in,
    get_current_workspace,
    login_with_browser,
    prompt_for_account_and_workspace,
    prompt_select_from_list,
)
from prefect.cli._utilities import (
    exit_with_error,
    exit_with_success,
    with_cli_exception_handling,
)

if TYPE_CHECKING:
    from prefect.client.schemas import Workspace

cloud_app: cyclopts.App = cyclopts.App(
    name="cloud",
    help="Authenticate and interact with Prefect Cloud.",
    version_flags=[],
    help_flags=["--help"],
)

# --- workspace sub-app ---
workspace_app: cyclopts.App = cyclopts.App(
    name="workspace",
    alias="workspaces",
    help="View and set Prefect Cloud Workspaces.",
    version_flags=[],
    help_flags=["--help"],
)
cloud_app.command(workspace_app)


# =====================================================================
# cloud login / logout
# =====================================================================


@cloud_app.command(name="login")
@with_cli_exception_handling
async def login(
    *,
    key: Annotated[
        str | None,
        cyclopts.Parameter(
            "--key", alias="-k", help="API Key to authenticate with Prefect"
        ),
    ] = None,
    workspace_handle: Annotated[
        str | None,
        cyclopts.Parameter(
            "--workspace",
            alias="-w",
            help="Full handle of workspace, in format '<account_handle>/<workspace_handle>'",
        ),
    ] = None,
):
    """Log in to Prefect Cloud.
    Creates a new profile configured to use the specified PREFECT_API_KEY.
    Uses a previously configured profile if it exists.
    """
    pass


@cloud_app.command(name="logout")
@with_cli_exception_handling
async def logout():
    """Logout the current workspace.
    Reset PREFECT_API_KEY and PREFECT_API_URL to default.
    """
    pass


# =====================================================================
# cloud workspace
# =====================================================================


@workspace_app.command(name="ls")
@with_cli_exception_handling
async def workspace_ls(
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
    """List available workspaces."""
    pass


@workspace_app.command(name="set")
@with_cli_exception_handling
async def workspace_set(
    *,
    workspace_handle: Annotated[
        str | None,
        cyclopts.Parameter(
            "--workspace",
            alias="-w",
            help="Full handle of workspace, in format '<account_handle>/<workspace_handle>'",
        ),
    ] = None,
):
    """Set current workspace. Shows a workspace picker if no workspace is specified."""
    pass


# =====================================================================
# Sub-app registrations
# =====================================================================

from prefect.cli.cloud.asset import asset_app  # noqa: E402
from prefect.cli.cloud.ip_allowlist import ip_allowlist_app  # noqa: E402
from prefect.cli.cloud.webhook import webhook_app  # noqa: E402

cloud_app.command(webhook_app)
cloud_app.command(ip_allowlist_app)
cloud_app.command(asset_app)
