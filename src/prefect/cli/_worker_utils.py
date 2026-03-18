"""Shared worker utilities used by both typer and cyclopts CLI implementations."""

from __future__ import annotations

from typing import TYPE_CHECKING, Optional, Type

from prefect._internal.integrations import KNOWN_EXTRAS_FOR_PACKAGES
from prefect.client.collections import get_collections_metadata_client
from prefect.client.orchestration import get_client
from prefect.client.schemas.filters import WorkQueueFilter, WorkQueueFilterName
from prefect.exceptions import ObjectNotFound
from prefect.plugins import load_prefect_collections
from prefect.utilities.dispatch import lookup_type
from prefect.workers.base import BaseWorker

if TYPE_CHECKING:
    from rich.console import Console


async def _check_work_pool_paused(work_pool_name: str) -> bool:
    pass


async def _check_work_queues_paused(
    work_pool_name: str, work_queues: Optional[list[str]]
) -> bool:
    """Check if all work queues in the work pool are paused.

    Args:
        work_pool_name: the name of the work pool to check
        work_queues: the names of the work queues to check
    """
    pass


async def _retrieve_worker_type_from_pool(
    console: "Console",
    exit_fn: object,
    work_pool_name: Optional[str] = None,
) -> str:
    """Discover the worker type for a work pool.

    Args:
        console: Rich console for output
        exit_fn: Called with an error message when the pool is push/managed
        work_pool_name: Name of the work pool
    """
    pass


def _load_worker_class(worker_type: str) -> Optional[Type[BaseWorker]]:
    pass


async def _install_package(
    console: "Console",
    package: str,
    upgrade: bool = False,
) -> None:
    pass


async def _find_package_for_worker_type(
    console: "Console",
    worker_type: str,
) -> Optional[str]:
    pass
