"""
Utilities for cyclopts CLI commands.

Mirrors prefect.cli._utilities but uses sys.exit instead of typer.Exit.
"""

import functools
import inspect
import json
import textwrap
import traceback
from typing import Any, Callable, NoReturn

import prefect.cli._app as _cli


def exit_with_error(message: str | Exception, code: int = 1, **kwargs: Any) -> NoReturn:
    """Print a stylized error message and exit with a non-zero code."""
    pass


def exit_with_success(message: str, **kwargs: Any) -> NoReturn:
    """Print a stylized success message and exit with a zero code."""
    pass


def with_cli_exception_handling(fn: Callable[..., Any]) -> Callable[..., Any]:
    pass


def load_json_key_values(
    cli_input: list[str], display_name: str
) -> dict[str, dict[str, Any] | str | int]:
    """Parse a list of "key=value" strings where the value is loaded as JSON."""
    pass
