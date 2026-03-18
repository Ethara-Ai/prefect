"""
Core primitives for running Prefect deployment steps.

Deployment steps are YAML representations of Python functions along with their inputs.

Whenever a step is run, the following actions are taken:

- The step's inputs and block / variable references are resolved (see [the `prefect deploy` documentation](https://docs.prefect.io/v3/how-to-guides/deployments/prefect-yaml#templating-options) for more details)
- The step's function is imported; if it cannot be found, the `requires` keyword is used to install the necessary packages
- The step's function is called with the resolved inputs
- The step's output is returned and used to resolve inputs for subsequent steps
"""

from __future__ import annotations

import os
import re
import subprocess
import warnings
from copy import deepcopy
from importlib import import_module
from typing import Any
from uuid import UUID

from prefect._internal.compatibility.deprecated import PrefectDeprecationWarning
from prefect._internal.concurrency.api import Call, from_async
from prefect._internal.installation import install_packages
from prefect._internal.integrations import KNOWN_EXTRAS_FOR_PACKAGES
from prefect.events.clients import get_events_client
from prefect.events.schemas.events import Event, RelatedResource, Resource
from prefect.logging.loggers import get_logger
from prefect.settings import PREFECT_DEBUG_MODE
from prefect.utilities.importtools import import_object
from prefect.utilities.templating import (
    apply_values,
    resolve_block_document_references,
    resolve_variables,
)

RESERVED_KEYWORDS = {"id", "requires"}


class StepExecutionError(Exception):
    """
    Raised when a step fails to execute.
    """


def _strip_version(requirement: str) -> str:
    """
    Strips the version from a requirement string.

    Args:
        requirement: A requirement string, e.g. "requests>=2.0.0"

    Returns:
        The package name, e.g. "requests"

    Examples:
        ```python
        _strip_version("s3fs>=2.0.0<3.0.0")
        # "s3fs"
        ```
    """
    pass


def _get_function_for_step(
    fully_qualified_name: str, requires: str | list[str] | None = None
):
    pass


async def run_step(
    step: dict[str, Any], upstream_outputs: dict[str, Any] | None = None
) -> dict[str, Any]:
    """
    Runs a step, returns the step's output.

    Steps are assumed to be in the format `{"importable.func.name": {"kwarg1": "value1", ...}}`.

    The 'id and 'requires' keywords are reserved for specific purposes and will be removed from the
    inputs before passing to the step function:

    This keyword is used to specify packages that should be installed before running the step.
    """
    pass


async def run_steps(
    steps: list[dict[str, Any]],
    upstream_outputs: dict[str, Any] | None = None,
    print_function: Any = print,
    deployment: Any | None = None,
    flow_run: Any | None = None,
    logger: Any | None = None,
) -> dict[str, Any]:
    pass


def _get_step_fully_qualified_name_and_inputs(step: dict) -> tuple[str, dict]:
    pass


async def _emit_pull_step_event(
    serialized_step: dict[str, Any],
    *,
    event_type: str,
    deployment: Any | None = None,
    flow_run: Any | None = None,
    logger: Any | None = None,
) -> None:
    # Get flow_run_id from flow_run param or environment
    pass
