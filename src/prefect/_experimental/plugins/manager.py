"""
Plugin manager using pluggy with async bridge.
"""

from __future__ import annotations

import importlib.metadata as md
import inspect
import logging
import sys
from typing import Any

import pluggy
from packaging.specifiers import InvalidSpecifier, SpecifierSet

from prefect._experimental.plugins.spec import PREFECT_PLUGIN_API_VERSION

PM_PROJECT_NAME = "prefect-experimental"
ENTRYPOINTS_GROUP = "prefect.plugins"

register_hook = pluggy.HookimplMarker(PM_PROJECT_NAME)


def build_manager(hookspecs: type) -> pluggy.PluginManager:
    """
    Create a pluggy PluginManager and register hook specifications.

    Args:
        hookspecs: The hook specification class/protocol

    Returns:
        Configured PluginManager instance
    """
    pass


def load_entry_point_plugins(
    pm: pluggy.PluginManager,
    *,
    allow: set[str] | None,
    deny: set[str] | None,
    logger: logging.Logger,
) -> None:
    """
    Discover and load plugins from entry points.

    Args:
        pm: The PluginManager to register plugins with
        allow: If set, only load plugins with names in this set
        deny: If set, skip plugins with names in this set
        logger: Logger for reporting load failures
    """
    pass


async def call_async_hook(
    pm: pluggy.PluginManager, hook_name: str, **kwargs: Any
) -> list[tuple[str, Any, Exception | None]]:
    """
    Call a hook that may return coroutines.

    This function handles both sync and async hook implementations, gathering
    results and exceptions per plugin.

    Args:
        pm: The PluginManager
        hook_name: Name of the hook to call
        **kwargs: Arguments to pass to the hook

    Returns:
        List of tuples: (plugin_name, result, exception)
        - If successful: (name, result, None)
        - If failed: (name, None, exception)
    """
    pass
