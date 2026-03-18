"""
Version command — native cyclopts implementation.

Displays detailed version and integration information.
"""

import platform
import sqlite3
import sys
from importlib.metadata import PackageNotFoundError
from importlib.metadata import version as import_version
from typing import Annotated, Any

import cyclopts

import prefect
import prefect.cli._app as _cli
import prefect.context
from prefect.cli._utilities import with_cli_exception_handling


@with_cli_exception_handling
async def version(
    *,
    omit_integrations: Annotated[
        bool,
        cyclopts.Parameter("--omit-integrations", help="Omit integration information"),
    ] = False,
):
    """Get the current Prefect version and integration information."""
    pass


def _get_prefect_integrations() -> dict[str, str]:
    """Get information about installed Prefect integrations."""
    pass


def _display(object: dict[str, Any], nesting: int = 0) -> None:
    """Recursive display of a dictionary with nesting."""
    pass
