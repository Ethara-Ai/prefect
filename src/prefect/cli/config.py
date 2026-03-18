"""
Config command — native cyclopts implementation.

Manages Prefect settings and profiles.
"""

import os
from pathlib import Path
from typing import Annotated, Any, Literal, Union, cast

import cyclopts
import orjson
from dotenv import dotenv_values

import prefect.cli._app as _cli
import prefect.context
import prefect.settings
from prefect._internal.compatibility.backports import tomllib
from prefect.cli._utilities import exit_with_error, exit_with_success
from prefect.exceptions import ProfileSettingsValidationError
from prefect.settings import Settings, get_current_settings
from prefect.settings.legacy import (
    Setting,
    _get_settings_fields,
    _get_valid_setting_names,
)
from prefect.utilities.annotations import NotSet
from prefect.utilities.collections import listrepr

config_app: cyclopts.App = cyclopts.App(
    name="config", help="View and set Prefect settings."
)


@config_app.command(name="set")
def set_(
    settings: Annotated[
        list[str], cyclopts.Parameter(help="Settings in VAR=VAL format")
    ],
) -> None:
    """
    Change the value for a setting by setting the value in the current profile.
    """
    pass


@config_app.command()
def validate() -> None:
    """
    Read and validate the current profile.

    Deprecated settings will be automatically converted to new names.
    """
    pass


@config_app.command()
def unset(
    setting_names: Annotated[
        list[str], cyclopts.Parameter(help="Setting names to unset")
    ],
    *,
    yes: Annotated[
        bool, cyclopts.Parameter("--yes", alias="-y", help="Skip confirmation")
    ] = False,
) -> None:
    """
    Restore the default value for a setting.

    Removes the setting from the current profile.
    """
    pass


@config_app.command()
def view(
    *,
    show_defaults: Annotated[
        bool,
        cyclopts.Parameter(
            "--show-defaults",
            negative="--hide-defaults",
            help="Show default values",
        ),
    ] = False,
    show_sources: Annotated[
        bool,
        cyclopts.Parameter(
            "--show-sources",
            negative="--hide-sources",
            help="Show value sources",
        ),
    ] = True,
    show_secrets: Annotated[
        bool,
        cyclopts.Parameter(
            "--show-secrets",
            negative="--hide-secrets",
            help="Show secret values",
        ),
    ] = False,
    output: Annotated[
        str | None,
        cyclopts.Parameter(
            "--output",
            alias="-o",
            help="Specify an output format. Currently supports: json",
        ),
    ] = None,
) -> None:
    """
    Display the current settings.
    """
    pass
