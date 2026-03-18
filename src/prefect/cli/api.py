"""
API command — native cyclopts implementation.

Make direct requests to the Prefect API.
"""

import json
import sys
from typing import Annotated, Any, Optional

import cyclopts

import prefect.cli._app as _cli
from prefect.cli._utilities import (
    exit_with_error,
    with_cli_exception_handling,
)

api_app: cyclopts.App = cyclopts.App(
    name="api",
    help="Interact with the Prefect API.",
    version_flags=[],
    help_flags=["--help"],
)


def _parse_headers(header_list: list[str]) -> dict[str, str]:
    """Parse header strings in format 'Key: Value' into a dict."""
    pass


def _parse_data(data: str | None) -> dict[str, Any] | str | None:
    """Parse data input - can be JSON string, @filename, or None."""
    pass


def _read_stdin_data() -> dict[str, Any] | None:
    """Read and parse JSON data from stdin if available."""
    pass


def _format_output(response: Any, verbose: bool) -> None:
    """Format and print the response using rich."""
    pass


def _get_exit_code(error: Exception) -> int:
    """Determine the appropriate exit code for an error."""
    pass


@api_app.default
@with_cli_exception_handling
async def api_request(
    method: str,
    path: str,
    *,
    data: Annotated[
        Optional[str],
        cyclopts.Parameter("--data", help="Request body as JSON string or @filename"),
    ] = None,
    headers: Annotated[
        Optional[list[str]],
        cyclopts.Parameter(
            "-H", alias="--header", help="Custom header in 'Key: Value' format"
        ),
    ] = None,
    verbose: Annotated[
        bool,
        cyclopts.Parameter(
            "-v", alias="--verbose", help="Show request/response headers"
        ),
    ] = False,
    root: Annotated[
        bool,
        cyclopts.Parameter("--root", help="Access API root level (e.g., /api/me)"),
    ] = False,
    account: Annotated[
        bool,
        cyclopts.Parameter("--account", help="Access account level (Cloud only)"),
    ] = False,
):
    """Make a direct request to the Prefect API."""
    pass
