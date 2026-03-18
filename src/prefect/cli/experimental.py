"""
Experimental command — native cyclopts implementation.

Access experimental features (subject to change).
"""

import cyclopts

import prefect.cli._app as _cli
from prefect.cli._utilities import with_cli_exception_handling

experimental_app: cyclopts.App = cyclopts.App(
    name="experimental",
    help="Access experimental features (subject to change).",
    version_flags=[],
    help_flags=["--help"],
)

plugins_app: cyclopts.App = cyclopts.App(
    name="plugins",
    help="Plugin system diagnostics.",
    version_flags=[],
    help_flags=["--help"],
)
experimental_app.command(plugins_app)


@plugins_app.command(name="diagnose")
@with_cli_exception_handling
async def diagnose():
    """Diagnose the experimental plugin system."""
    pass
