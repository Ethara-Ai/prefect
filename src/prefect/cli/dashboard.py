"""
Dashboard command — native cyclopts implementation.

Open the Prefect UI in the browser.
"""

import webbrowser

import cyclopts

from prefect.cli._utilities import (
    exit_with_error,
    exit_with_success,
    with_cli_exception_handling,
)

dashboard_app: cyclopts.App = cyclopts.App(
    name="dashboard",
    help="Commands for interacting with the Prefect UI.",
    version_flags=[],
    help_flags=["--help"],
)


@dashboard_app.command(name="open")
@with_cli_exception_handling
async def open_dashboard():
    """Open the Prefect UI in the browser."""
    pass
