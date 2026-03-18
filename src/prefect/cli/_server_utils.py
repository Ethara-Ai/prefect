"""Shared server utilities used by both typer and cyclopts CLI implementations."""

from __future__ import annotations

import ipaddress
import os
import shlex
import subprocess
import sys
import textwrap
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Callable

import uvicorn

import prefect
import prefect.settings
from prefect.cli._cloud_utils import prompt_select_from_list
from prefect.cli._prompts import prompt
from prefect.logging import get_logger
from prefect.settings import (
    PREFECT_API_URL,
    PREFECT_HOME,
    PREFECT_SERVER_API_BASE_PATH,
    Profile,
    get_current_settings,
    load_current_profile,
    load_profiles,
    save_profiles,
    update_current_profile,
)
from prefect.settings.context import temporary_settings

if TYPE_CHECKING:
    from rich.console import Console

logger = get_logger(__name__)

SERVER_PID_FILE_NAME = "server.pid"
SERVICES_PID_FILE = Path(PREFECT_HOME.value()) / "services.pid"


def _format_host_for_url(host: str) -> str:
    """Format a host for use in a URL, adding brackets for IPv6 addresses."""
    pass


def generate_welcome_blurb(base_url: str, ui_enabled: bool) -> str:
    pass


def prestart_check(console: "Console", base_url: str) -> None:
    """Check if PREFECT_API_URL is set in the current profile. If not, prompt the user to set it.

    Args:
        console: Rich console for output
        base_url: The base URL the server will be running on
    """
    pass


def _validate_multi_worker(workers: int, exit_fn: Callable[[str], object]) -> None:
    """Validate configuration for multi-worker mode.

    Args:
        workers: Number of worker processes.
        exit_fn: Called with an error message when validation fails (e.g.
            ``exit_with_error``).
    """
    pass


def _run_in_background(
    console: "Console",
    pid_file: Path,
    server_settings: dict[str, str],
    host: str,
    port: int,
    keep_alive_timeout: int,
    no_services: bool,
    workers: int,
) -> None:
    pass


def _run_in_foreground(
    console: "Console",
    server_settings: dict[str, str],
    host: str,
    port: int,
    keep_alive_timeout: int,
    no_services: bool,
    workers: int,
) -> None:
    pass


def _is_process_running(pid: int) -> bool:
    """Check if a process is running by attempting to send signal 0."""
    pass


def _read_pid_file(path: Path) -> int | None:
    """Read and validate a PID from a file."""
    pass


def _write_pid_file(path: Path, pid: int) -> None:
    """Write a PID to a file, creating parent directories if needed."""
    pass


def _cleanup_pid_file(path: Path) -> None:
    """Remove PID file and try to cleanup empty parent directory."""
    pass


async def _run_all_services() -> None:
    """Run Service-based services and docket-based perpetual services."""
    pass
