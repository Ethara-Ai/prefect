"""
Task command — native cyclopts implementation.

Work with task scheduling.
"""

import inspect
import logging
from typing import Annotated, Any, Optional

import cyclopts

from prefect.cli._utilities import (
    exit_with_error,
    with_cli_exception_handling,
)
from prefect.logging import get_logger

task_app: cyclopts.App = cyclopts.App(
    name="task",
    help="Work with task scheduling.",
    version_flags=[],
    help_flags=["--help"],
)

logger: logging.Logger = get_logger("prefect.cli.task")


async def task_serve(*args: Any, **kwargs: Any) -> Any:
    pass


def _import_tasks_from_module(module: str) -> list[Any]:
    pass


@task_app.command()
@with_cli_exception_handling
async def serve(
    entrypoints: Annotated[
        Optional[list[str]],
        cyclopts.Parameter(
            help="The paths to one or more tasks, in the form of `./path/to/file.py:task_func_name`.",
        ),
    ] = None,
    *,
    module: Annotated[
        Optional[list[str]],
        cyclopts.Parameter(
            "--module",
            alias="-m",
            help="The module(s) to import the tasks from.",
        ),
    ] = None,
    limit: Annotated[
        int,
        cyclopts.Parameter(
            "--limit",
            help="The maximum number of tasks that can be run concurrently. Defaults to 10.",
        ),
    ] = 10,
):
    """Serve the provided tasks so that their runs may be submitted to and executed in the engine."""
    pass
