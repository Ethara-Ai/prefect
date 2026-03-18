"""
Transfer command — native cyclopts implementation.

Transfer resources between workspaces.
"""

from __future__ import annotations

import uuid
from typing import TYPE_CHECKING, Annotated, Any

import cyclopts
from rich.console import Console
from rich.panel import Panel
from rich.progress import (
    Progress,
    SpinnerColumn,
    TextColumn,
)
from rich.table import Table

import prefect.cli._app as _cli
from prefect.cli._transfer_utils import (
    collect_resources,
    execute_transfer,
    find_root_resources,
    get_resource_display_name,
)
from prefect.cli._utilities import (
    exit_with_error,
    exit_with_success,
    with_cli_exception_handling,
)

if TYPE_CHECKING:
    from prefect.cli.transfer._migratable_resources import MigratableProtocol

transfer_app: cyclopts.App = cyclopts.App(
    name="transfer",
    help="Transfer resources from one Prefect profile to another.\n\nAutomatically handles dependencies between resources and transfers them in the correct order.",
    version_flags=[],
    help_flags=["--help"],
)


@transfer_app.default
@with_cli_exception_handling
async def transfer(
    *,
    from_profile: Annotated[
        str,
        cyclopts.Parameter("--from", help="Source profile to transfer resources from"),
    ],
    to_profile: Annotated[
        str,
        cyclopts.Parameter("--to", help="Target profile to transfer resources to"),
    ],
):
    """Transfer resources from one Prefect profile to another.

    Automatically handles dependencies between resources and transfers them
    in the correct order.
    """
    pass


def _display_results(
    results: dict[uuid.UUID, Any],
    nodes: dict[uuid.UUID, "MigratableProtocol"],
    console: Console,
):
    """Display transfer results."""
    pass
