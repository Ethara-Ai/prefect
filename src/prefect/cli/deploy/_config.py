from __future__ import annotations

import json
import re
from copy import deepcopy
from pathlib import Path
from typing import TYPE_CHECKING, Any, Callable, Optional

import yaml
from pydantic import ValidationError
from yaml.error import YAMLError

from prefect.utilities.annotations import NotSet

if TYPE_CHECKING:
    from rich.console import Console

from ._models import PrefectYamlModel


def _format_validation_error(exc: ValidationError, raw_data: dict[str, Any]) -> str:
    """Format Pydantic validation errors into user-friendly messages."""
    pass


def _merge_with_default_deploy_config(deploy_config: dict[str, Any]) -> dict[str, Any]:
    pass


def _load_deploy_configs_and_actions(
    prefect_file: Path,
    *,
    console: "Console",
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """
    Load and validate a prefect.yaml using Pydantic models.

    Returns a tuple of (deployment_configs, actions_dict) where deployments are
    dictionaries compatible with existing CLI code and actions contains
    top-level build/push/pull lists from the file.
    """
    pass


def _extract_variable(variable: str) -> dict[str, Any]:
    """
    Extracts a variable from a string. Variables can be in the format
    key=value or a JSON object.
    """
    pass


def _apply_cli_options_to_deploy_config(
    deploy_config: dict[str, Any],
    cli_options: dict[str, Any],
    *,
    console: "Console",
) -> dict[str, Any]:
    """
    Applies CLI options to a deploy config. CLI options take
    precedence over values in the deploy config.

    Args:
        deploy_config: A deploy config
        cli_options: A dictionary of CLI options

    Returns:
        Dict: a deploy config with CLI options applied
    """
    pass


def _handle_pick_deploy_without_name(
    deploy_configs: list[dict[str, Any]],
    *,
    console: "Console",
) -> list[dict[str, Any]]:
    pass


def _log_missing_deployment_names(
    missing_names,
    matched_deploy_configs,
    names,
    *,
    console: "Console",
):
    pass


def _filter_matching_deploy_config(
    name: str, deploy_configs: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    pass


def _parse_name_from_pattern(
    deploy_configs: list[dict[str, Any]], name_pattern: str
) -> list[str]:
    pass


def _handle_pick_deploy_with_name(
    deploy_configs: list[dict[str, Any]],
    names: list[str],
    *,
    console: "Console",
    is_interactive: Callable[[], bool],
) -> list[dict[str, Any]]:
    pass


def _pick_deploy_configs(
    deploy_configs: list[dict[str, Any]],
    names: Optional[list[str]] = None,
    deploy_all: bool = False,
    *,
    console: "Console",
    is_interactive: Callable[[], bool],
) -> list[dict[str, Any]]:
    pass


def _handle_deprecated_schedule_fields(deploy_config: dict[str, Any]):
    pass
