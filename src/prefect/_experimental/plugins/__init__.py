"""
Experimental plugin system for Prefect.

This module provides a startup hook system that allows third-party packages
to run initialization code before Prefect CLI commands, workers, or agents
start their main work.

**Note: This is an experimental API and is subject to change.**
"""

from __future__ import annotations
from typing import Any

import anyio

from prefect._experimental.plugins.apply import apply_setup_result, summarize_env
from prefect._experimental.plugins.diagnostics import SetupSummary
from prefect._experimental.plugins.manager import (
    build_manager,
    call_async_hook,
    load_entry_point_plugins,
    register_hook,
)
from prefect._experimental.plugins.spec import (
    PREFECT_PLUGIN_API_VERSION,
    HookContext,
    HookSpec,
    SetupResult,
)
from prefect.settings import get_current_settings

__all__ = [
    "run_startup_hooks",
    "HookContext",
    "SetupResult",
    "HookSpec",
    "SetupSummary",
    "PREFECT_PLUGIN_API_VERSION",
    "register_hook",
]


async def run_startup_hooks(ctx: HookContext) -> list[SetupSummary]:
    """
    Run all registered plugin startup hooks.

    This is the main entry point for the plugin system. It:
    1. Checks if plugins are enabled via configuration
    2. Discovers and loads plugins from entry points
    3. Calls setup_environment hooks (respecting timeouts)
    4. Applies environment changes from successful hooks
    5. Returns diagnostic summaries

    Args:
        ctx: Context object with Prefect version, API URL, and logger factory

    Returns:
        List of SetupSummary objects describing what each plugin did

    Raises:
        SystemExit: In strict mode, if a required plugin fails
    """
    pass
