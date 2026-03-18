"""Shared transfer utilities used by both typer and cyclopts CLI implementations."""

from __future__ import annotations

import asyncio
import uuid
from typing import TYPE_CHECKING, Any, Callable, Sequence

from rich.console import Console
from rich.progress import (
    BarColumn,
    Progress,
    TaskProgressColumn,
    TextColumn,
)

if TYPE_CHECKING:
    from prefect.cli.transfer._migratable_resources import MigratableProtocol


async def collect_resources(client: Any) -> Sequence["MigratableProtocol"]:
    """Collect all resources from the source profile."""
    pass


async def find_root_resources(
    resources: Sequence["MigratableProtocol"],
) -> Sequence["MigratableProtocol"]:
    """Find resources that aren't dependencies of any other resource."""
    pass


async def execute_transfer(dag: Any, console: Console) -> dict[uuid.UUID, Any]:
    """Execute the transfer with progress reporting."""
    pass


def get_resource_display_name(resource: "MigratableProtocol") -> str:
    """Get a display name for a resource."""
    pass
