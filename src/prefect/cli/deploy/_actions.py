from __future__ import annotations

import os
from getpass import GetPassWarning
from pathlib import Path
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional

from prefect.blocks.system import Secret
from prefect.cli._prompts import (
    confirm,
    prompt,
    prompt_select_blob_storage_credentials,
    prompt_select_remote_flow_storage,
)
from prefect.utilities._git import get_git_branch, get_git_remote_origin_url
from prefect.utilities.slugify import slugify

if TYPE_CHECKING:
    from rich.console import Console


async def _generate_git_clone_pull_step(
    console: "Console",
    deploy_config: dict[str, Any],
    remote_url: str,
) -> list[dict[str, Any]]:
    # confirm/prompt imported from concrete module

    pass


async def _generate_pull_step_for_build_docker_image(
    console: "Console", deploy_config: Dict[str, Any], auto: bool = True
) -> list[dict[str, Any]]:
    pass


async def _check_for_build_docker_image_step(
    build_action: List[Dict],
) -> Optional[Dict[str, Any]]:
    pass


async def _generate_actions_for_remote_flow_storage(
    console: "Console", deploy_config: dict[str, Any], actions: list[dict[str, Any]]
) -> dict[str, list[dict[str, Any]]]:
    # prompt + selection helpers imported from concrete module

    pass


async def _generate_default_pull_action(
    console: "Console",
    deploy_config: dict[str, Any],
    actions: list[dict[str, Any]],
    *,
    is_interactive: Callable[[], bool],
) -> list[dict[str, Any]]:
    pass
