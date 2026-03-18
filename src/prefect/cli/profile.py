"""
Profile command — native cyclopts implementation.

Manages Prefect profiles.
"""

import os
import shutil
import textwrap
from typing import Annotated, Optional

import cyclopts
import orjson
from rich.progress import Progress, SpinnerColumn, TextColumn
from rich.prompt import Confirm
from rich.table import Table

import prefect.cli._app as _cli
import prefect.context
import prefect.settings
from prefect.cli._utilities import (
    exit_with_error,
    exit_with_success,
    with_cli_exception_handling,
)
from prefect.context import use_profile
from prefect.settings import ProfilesCollection
from prefect.settings.profiles import _read_profiles_from, _write_profiles_to
from prefect.utilities.collections import AutoEnum

profile_app: cyclopts.App = cyclopts.App(
    name="profile", alias="profiles", help="Select and manage Prefect profiles."
)


@profile_app.command()
@with_cli_exception_handling
def ls(
    *,
    output: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--output",
            alias="-o",
            help="Specify an output format. Currently supports: json",
        ),
    ] = None,
):
    """
    List profile names.
    """
    pass


@profile_app.command()
@with_cli_exception_handling
def create(
    name: str,
    *,
    from_name: Annotated[
        Optional[str],
        cyclopts.Parameter("--from", help="Copy an existing profile."),
    ] = None,
):
    """
    Create a new profile.
    """
    pass


@profile_app.command()
@with_cli_exception_handling
async def use(name: str):
    """
    Set the given profile to active.
    """
    pass


@profile_app.command()
@with_cli_exception_handling
def delete(name: str):
    """
    Delete the given profile.
    """
    pass


@profile_app.command()
@with_cli_exception_handling
def rename(name: str, new_name: str):
    """
    Change the name of a profile.
    """
    pass


@profile_app.command()
@with_cli_exception_handling
def inspect(
    name: Annotated[
        Optional[str],
        cyclopts.Parameter(help="Name of profile to inspect; defaults to active."),
    ] = None,
    *,
    output: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--output",
            alias="-o",
            help="Specify an output format. Currently supports: json",
        ),
    ] = None,
):
    """
    Display settings from a given profile; defaults to active.
    """
    pass


@profile_app.command(name="populate-defaults")
@with_cli_exception_handling
def populate_defaults():
    """
    Populate the profiles configuration with default base profiles,
    preserving existing user profiles.
    """
    pass


def _show_profile_changes(
    user_profiles: ProfilesCollection, default_profiles: ProfilesCollection
) -> bool:
    """Show proposed profile changes and return True if there are any."""
    pass


# Re-export for backwards compatibility (tests import show_profile_changes)
show_profile_changes = _show_profile_changes


class ConnectionStatus(AutoEnum):
    CLOUD_CONNECTED = AutoEnum.auto()
    CLOUD_ERROR = AutoEnum.auto()
    CLOUD_UNAUTHORIZED = AutoEnum.auto()
    SERVER_CONNECTED = AutoEnum.auto()
    SERVER_ERROR = AutoEnum.auto()
    UNCONFIGURED = AutoEnum.auto()
    EPHEMERAL = AutoEnum.auto()
    INVALID_API = AutoEnum.auto()


async def check_server_connection() -> ConnectionStatus:
    pass
