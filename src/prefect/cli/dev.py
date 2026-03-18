"""
Dev command — native cyclopts implementation.

Internal Prefect development commands.
"""

import os
import platform
import shutil
import subprocess
import sys
import textwrap
import time
from functools import partial
from typing import Annotated, Optional

import cyclopts

import prefect.cli._app as _cli
from prefect.cli._utilities import (
    exit_with_error,
    exit_with_success,
    with_cli_exception_handling,
)

# Module-level import for test patchability
from prefect.utilities.processutils import run_process  # noqa: E402

DEV_HELP = """
Internal Prefect development.

Note that many of these commands require extra dependencies (such as npm and MkDocs)
to function properly.
"""

dev_app: cyclopts.App = cyclopts.App(
    name="dev",
    help=DEV_HELP,
    version_flags=[],
    help_flags=["--help"],
)


def _exit_with_error_if_not_editable_install() -> None:
    pass


@dev_app.command(name="build-docs")
@with_cli_exception_handling
def build_docs(schema_path: Optional[str] = None):
    """Builds REST API reference documentation for static display."""
    pass


@dev_app.command(name="build-ui")
@with_cli_exception_handling
def build_ui(no_install: bool = False):
    """Installs dependencies and builds UI locally. Requires npm."""
    pass


@dev_app.command(name="ui")
@with_cli_exception_handling
async def ui():
    """Starts a hot-reloading development UI."""
    pass


@dev_app.command(name="api")
@with_cli_exception_handling
async def api(
    *,
    host: Annotated[
        Optional[str],
        cyclopts.Parameter("--host", help="API host address."),
    ] = None,
    port: Annotated[
        Optional[int],
        cyclopts.Parameter("--port", help="API port number."),
    ] = None,
    log_level: Annotated[
        str,
        cyclopts.Parameter("--log-level", help="Log level for the server."),
    ] = "DEBUG",
    services: Annotated[
        bool,
        cyclopts.Parameter("--services/--no-services", help="Run services in app."),
    ] = True,
):
    """Starts a hot-reloading development API."""
    pass


@dev_app.command(name="start")
@with_cli_exception_handling
async def start(
    *,
    exclude_api: Annotated[
        bool,
        cyclopts.Parameter("--no-api", negative="", help="Exclude the API service."),
    ] = False,
    exclude_ui: Annotated[
        bool,
        cyclopts.Parameter("--no-ui", negative="", help="Exclude the UI service."),
    ] = False,
):
    """Starts a hot-reloading development server with API, UI, and agent processes."""
    pass


@dev_app.command(name="build-image")
@with_cli_exception_handling
def build_image(
    *,
    arch: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--arch",
            help=(
                "The architecture to build the container for. "
                "Defaults to the architecture of the host Python. "
                f"[default: {platform.machine()}]"
            ),
        ),
    ] = None,
    python_version: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--python-version",
            help=(
                "The Python version to build the container for. "
                "Defaults to the version of the host Python."
            ),
        ),
    ] = None,
    flavor: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--flavor",
            help=(
                "An alternative flavor to build, for example 'conda'. "
                "Defaults to the standard Python base image"
            ),
        ),
    ] = None,
    build_arg: Annotated[
        list[str],
        cyclopts.Parameter(
            "--build-arg",
            help=(
                "This will directly pass a --build-arg into the docker build process. "
                "Can be added to the command line multiple times."
            ),
        ),
    ] = [],
    dry_run: Annotated[
        bool,
        cyclopts.Parameter("--dry-run", help="Print the command instead of running."),
    ] = False,
):
    """Build a docker image for development."""
    pass


@dev_app.command(name="container")
@with_cli_exception_handling
def container(
    *,
    bg: Annotated[
        bool,
        cyclopts.Parameter("--bg", help="Run in background."),
    ] = False,
    name: Annotated[
        str,
        cyclopts.Parameter("--name", help="Container name."),
    ] = "prefect-dev",
    api: Annotated[
        bool,
        cyclopts.Parameter("--api/--no-api", help="Start API in container."),
    ] = True,
    tag: Annotated[
        Optional[str],
        cyclopts.Parameter("--tag", help="Docker image tag."),
    ] = None,
):
    """Run a docker container with local code mounted and installed."""
    pass
