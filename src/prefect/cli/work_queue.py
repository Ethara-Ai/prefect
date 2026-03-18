"""
Work queue command — native cyclopts implementation.

Manage work queues.
"""

from __future__ import annotations

import datetime
import warnings
from textwrap import dedent
from typing import Annotated, Optional, Union
from uuid import UUID

import cyclopts
import orjson
from rich.pretty import Pretty
from rich.table import Table

import prefect.cli._app as _cli
from prefect.cli._utilities import (
    exit_with_error,
    exit_with_success,
    with_cli_exception_handling,
)

work_queue_app: cyclopts.App = cyclopts.App(
    name="work-queue",
    alias="work-queues",
    help="Manage work queues.",
    version_flags=[],
    help_flags=["--help"],
)


async def _get_work_queue_id_from_name_or_id(
    name_or_id: Union[UUID, str], work_pool_name: Optional[str] = None
) -> UUID:
    """For backwards-compatibility, the main argument can be a name or an ID."""
    pass


@work_queue_app.command(name="create")
@with_cli_exception_handling
async def create(
    name: Annotated[
        str, cyclopts.Parameter(help="The unique name to assign this work queue")
    ],
    *,
    limit: Annotated[
        Optional[int],
        cyclopts.Parameter(
            "--limit", alias="-l", help="The concurrency limit to set on the queue."
        ),
    ] = None,
    pool: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--pool",
            alias="-p",
            help="The name of the work pool to create the work queue in.",
        ),
    ] = None,
    priority: Annotated[
        Optional[int],
        cyclopts.Parameter(
            "--priority",
            alias="-q",
            help="The associated priority for the created work queue",
        ),
    ] = None,
):
    """Create a work queue."""
    pass


@work_queue_app.command(name="set-concurrency-limit")
@with_cli_exception_handling
async def set_concurrency_limit(
    name: Annotated[str, cyclopts.Parameter(help="The name or ID of the work queue")],
    limit: Annotated[
        int, cyclopts.Parameter(help="The concurrency limit to set on the queue.")
    ],
    *,
    pool: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--pool",
            alias="-p",
            help="The name of the work pool that the work queue belongs to.",
        ),
    ] = None,
):
    """Set a concurrency limit on a work queue."""
    pass


@work_queue_app.command(name="clear-concurrency-limit")
@with_cli_exception_handling
async def clear_concurrency_limit(
    name: Annotated[
        str, cyclopts.Parameter(help="The name or ID of the work queue to clear")
    ],
    *,
    pool: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--pool",
            alias="-p",
            help="The name of the work pool that the work queue belongs to.",
        ),
    ] = None,
):
    """Clear any concurrency limits from a work queue."""
    pass


@work_queue_app.command(name="pause")
@with_cli_exception_handling
async def pause(
    name: Annotated[
        str, cyclopts.Parameter(help="The name or ID of the work queue to pause")
    ],
    *,
    pool: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--pool",
            alias="-p",
            help="The name of the work pool that the work queue belongs to.",
        ),
    ] = None,
):
    """Pause a work queue."""
    pass


@work_queue_app.command(name="resume")
@with_cli_exception_handling
async def resume(
    name: Annotated[
        str, cyclopts.Parameter(help="The name or ID of the work queue to resume")
    ],
    *,
    pool: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--pool",
            alias="-p",
            help="The name of the work pool that the work queue belongs to.",
        ),
    ] = None,
):
    """Resume a paused work queue."""
    pass


@work_queue_app.command(name="inspect")
@with_cli_exception_handling
async def inspect(
    name: Annotated[
        str,
        cyclopts.Parameter(help="The name or ID of the work queue to inspect"),
    ],
    *,
    pool: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--pool",
            alias="-p",
            help="The name of the work pool that the work queue belongs to.",
        ),
    ] = None,
    output: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--output",
            alias="-o",
            help="Specify an output format. Currently supports: json",
        ),
    ] = None,
):
    """Inspect a work queue by ID."""
    pass


@work_queue_app.command(name="ls")
@with_cli_exception_handling
async def ls(
    *,
    verbose: Annotated[
        bool,
        cyclopts.Parameter("--verbose", alias="-v", help="Display more information."),
    ] = False,
    work_queue_prefix: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--match",
            alias="-m",
            help="Will match work queues with names that start with the specified prefix string",
        ),
    ] = None,
    pool: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--pool",
            alias="-p",
            help="The name of the work pool containing the work queues to list.",
        ),
    ] = None,
    output: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--output",
            alias="-o",
            help="Specify an output format. Currently supports: json",
        ),
    ] = None,
):
    """View all work queues."""
    pass


@work_queue_app.command(name="preview")
@with_cli_exception_handling
async def preview(
    name: Annotated[
        str,
        cyclopts.Parameter(help="The name or ID of the work queue to preview"),
    ],
    *,
    hours: Annotated[
        Optional[int],
        cyclopts.Parameter(
            "--hours",
            alias="-h",
            help="The number of hours to look ahead; defaults to 1 hour",
        ),
    ] = None,
    pool: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--pool",
            alias="-p",
            help="The name of the work pool that the work queue belongs to.",
        ),
    ] = None,
    output: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--output",
            alias="-o",
            help="Specify an output format. Currently supports: json",
        ),
    ] = None,
):
    """Preview a work queue."""
    pass


@work_queue_app.command(name="delete")
@with_cli_exception_handling
async def delete(
    name: Annotated[
        str, cyclopts.Parameter(help="The name or ID of the work queue to delete")
    ],
    *,
    pool: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--pool",
            alias="-p",
            help="The name of the work pool containing the work queue to delete.",
        ),
    ] = None,
):
    """Delete a work queue by ID."""
    pass


@work_queue_app.command(name="read-runs")
@with_cli_exception_handling
async def read_wq_runs(
    name: Annotated[
        str, cyclopts.Parameter(help="The name or ID of the work queue to poll")
    ],
    *,
    pool: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--pool",
            alias="-p",
            help="The name of the work pool containing the work queue to poll.",
        ),
    ] = None,
):
    """Get runs in a work queue.

    Note that this will trigger an artificial poll of the work queue.
    """
    pass
