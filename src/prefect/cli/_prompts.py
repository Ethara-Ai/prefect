"""
Utilities for prompting the user for input
"""

from __future__ import annotations

import asyncio
import os
import shutil
from datetime import timedelta
from getpass import GetPassWarning
from typing import (
    TYPE_CHECKING,
    Any,
    Coroutine,
    Optional,
    TypeVar,
    Union,
    overload,
)

import anyio
import readchar
from rich.console import Console, Group, RenderableType
from rich.live import Live
from rich.progress import Progress, SpinnerColumn, TextColumn
from rich.prompt import Confirm, InvalidResponse, Prompt, PromptBase
from rich.table import Table

from prefect._internal.installation import ainstall_packages
from prefect.cli._utilities import exit_with_error
from prefect.client.collections import get_collections_metadata_client
from prefect.client.schemas.actions import (
    BlockDocumentCreate,
    WorkPoolCreate,
)
from prefect.client.schemas.schedules import (
    CronSchedule,
    IntervalSchedule,
    RRuleSchedule,
    is_valid_timezone,
)
from prefect.client.utilities import client_injector
from prefect.exceptions import ObjectAlreadyExists, ObjectNotFound
from prefect.flows import load_flow_from_entrypoint
from prefect.logging.loggers import get_logger
from prefect.utilities import urls
from prefect.utilities._ast import find_flow_functions_in_file
from prefect.utilities._git import get_git_remote_origin_url
from prefect.utilities.filesystem import filter_files
from prefect.utilities.slugify import slugify

if TYPE_CHECKING:
    from prefect.client.orchestration import PrefectClient

T = TypeVar("T", bound=RenderableType)

STORAGE_PROVIDER_TO_CREDS_BLOCK = {
    "s3": "aws-credentials",
    "gcs": "gcp-credentials",
    "azure_blob_storage": "azure-blob-storage-credentials",
}

REQUIRED_FIELDS_FOR_CREDS_BLOCK = {
    "aws-credentials": ["aws_access_key_id", "aws_secret_access_key"],
    "gcp-credentials": ["project", "service_account_file"],
    "azure-blob-storage-credentials": ["account_url", "connection_string"],
}


logger = get_logger(__name__)


async def search_for_flow_functions(
    directory: str = ".", exclude_patterns: list[str] | None = None
) -> list[dict[str, str]]:
    """
    Search for flow functions in the provided directory. If no directory is provided,
    the current working directory is used.

    Args:
        directory: The directory to search in
        exclude_patterns: List of patterns to exclude from the search, defaults to
            ["**/site-packages/**"]

    Returns:
        List[Dict]: the flow name, function name, and filepath of all flow functions found
    """
    pass


def prompt(message: str, **kwargs: Any) -> str:
    """Utility to prompt the user for input with consistent styling"""
    pass


def confirm(message: str, **kwargs: Any) -> bool:
    """Utility to prompt the user for confirmation with consistent styling"""
    pass


@overload
def prompt_select_from_table(
    console: Console,
    prompt: str,
    columns: list[dict[str, str]],
    data: list[dict[str, T]],
    table_kwargs: dict[str, Any] | None = None,
    opt_out_message: None = None,
    opt_out_response: Any = None,
) -> dict[str, T]: ...


@overload
def prompt_select_from_table(
    console: Console,
    prompt: str,
    columns: list[dict[str, str]],
    data: list[dict[str, T]],
    table_kwargs: dict[str, Any] | None = None,
    opt_out_message: str = "",
    opt_out_response: Any = None,
) -> dict[str, T] | None: ...


def prompt_select_from_table(
    console: Console,
    prompt: str,
    columns: list[dict[str, str]],
    data: list[dict[str, T]],
    table_kwargs: dict[str, Any] | None = None,
    opt_out_message: str | None = None,
    opt_out_response: Any = None,
) -> dict[str, T] | None:
    """
    Given a list of columns and some data, display options to user in a table
    and prompt them to select one.

    Args:
        prompt: A prompt to display to the user before the table.
        columns: A list of dicts with keys `header` and `key` to display in
            the table. The `header` value will be displayed in the table header
            and the `key` value will be used to lookup the value for each row
            in the provided data.
        data: A list of dicts with keys corresponding to the `key` values in
            the `columns` argument.
        table_kwargs: Additional kwargs to pass to the `rich.Table` constructor.
    Returns:
        dict: Data representation of the selected row
    """
    pass


# Interval schedule prompting utilities
class IntervalValuePrompt(PromptBase[timedelta]):
    response_type: type[timedelta] = timedelta
    validate_error_message = (
        "[prompt.invalid]Please enter a valid interval denoted in seconds"
    )

    def process_response(self, value: str) -> timedelta:
        pass


def prompt_interval_schedule(console: Console) -> IntervalSchedule:
    """
    Prompt the user for an interval in seconds.
    """
    pass


# Cron schedule prompting utilities


class CronStringPrompt(PromptBase[str]):
    response_type: type[str] = str
    validate_error_message = "[prompt.invalid]Please enter a valid cron string"

    def process_response(self, value: str) -> str:
        pass


class CronTimezonePrompt(PromptBase[str]):
    response_type: type[str] = str
    validate_error_message = "[prompt.invalid]Please enter a valid timezone."

    def process_response(self, value: str) -> str:
        pass


def prompt_cron_schedule(console: Console) -> CronSchedule:
    """
    Prompt the user for a cron string and timezone.
    """
    pass


# RRule schedule prompting utilities


class RRuleStringPrompt(PromptBase[str]):
    response_type: type[str] = str
    validate_error_message = "[prompt.invalid]Please enter a valid RRule string"

    def process_response(self, value: str) -> str:
        pass


class RRuleTimezonePrompt(PromptBase[str]):
    response_type: type[str] = str
    validate_error_message = "[prompt.invalid]Please enter a valid timezone."

    def process_response(self, value: str) -> str:
        pass


def prompt_rrule_schedule(console: Console) -> RRuleSchedule:
    """
    Prompts the user to enter an RRule string and timezone.
    """
    pass


# Schedule type prompting utilities


def prompt_schedule_type(console: Console) -> str:
    """
    Prompts the user to select a schedule type from a list of options.
    """
    pass


def prompt_schedules(console: Console) -> list[dict[str, Any]]:
    """
    Prompt the user to configure schedules for a deployment.
    """
    pass


@client_injector
async def prompt_select_work_pool(
    client: "PrefectClient",
    console: Console,
    prompt: str = "Which work pool would you like to deploy this flow to?",
) -> str:
    pass


async def prompt_build_custom_docker_image(
    console: Console,
    deployment_config: dict[str, Any],
) -> dict[str, Any] | None:
    pass


async def prompt_push_custom_docker_image(
    console: Console,
    deployment_config: dict[str, Any],
    build_docker_image_step: dict[str, Any],
) -> tuple[dict[str, Any] | None, dict[str, Any]]:
    pass


@client_injector
async def prompt_create_work_pool(
    client: "PrefectClient",
    console: Console,
):
    pass


class EntrypointPrompt(PromptBase[str]):
    response_type: type[str] = str
    validate_error_message = "[prompt.invalid]Please enter a valid flow entrypoint."

    def process_response(self, value: str) -> str:
        pass


async def prompt_entrypoint(console: Console) -> str:
    """
    Prompt the user for a flow entrypoint. Will search for flow functions in the
    current working directory and nested subdirectories to prompt the user to select
    from a list of discovered flows. If no flows are found, the user will be prompted
    to enter a flow entrypoint manually.
    """
    pass


@client_injector
async def prompt_select_remote_flow_storage(
    client: "PrefectClient", console: Console
) -> Optional[str]:
    pass


@client_injector
async def prompt_select_blob_storage_credentials(
    client: "PrefectClient",
    console: Console,
    storage_provider: str,
) -> str:
    """
    Prompt the user for blob storage credentials.

    Returns a jinja template string that references a credentials block.
    """
    pass
