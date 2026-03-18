"""
Shell command — native cyclopts implementation.

Run shell commands as Prefect flows.
"""

import logging
import subprocess
import sys
import threading
from typing import IO, Annotated, Any, Callable, Optional

import cyclopts

import prefect.cli._app as _cli
from prefect.cli._utilities import (
    exit_with_error,
    with_cli_exception_handling,
)

shell_app: cyclopts.App = cyclopts.App(
    name="shell", help="Serve and watch shell commands as Prefect flows."
)


def output_stream(pipe: IO[str], logger_function: Callable[[str], None]) -> None:
    """Read from a pipe line by line and log using the provided logging function."""
    pass


def output_collect(pipe: IO[str], container: list[str]) -> None:
    """Collect output from a subprocess pipe and store it in a container list."""
    pass


@__import__("prefect").flow
def run_shell_process(
    command: str,
    log_output: bool = True,
    stream_stdout: bool = False,
    log_stderr: bool = False,
    popen_kwargs: Optional[dict[str, Any]] = None,
):
    """Execute a shell command and log its output.

    Designed for use within Prefect flows to run shell commands as part of
    task execution.

    Args:
        command: The shell command to execute.
        log_output: If True, log stdout/stderr to Prefect logs.
        stream_stdout: If True, stream stdout to Prefect logs.
        log_stderr: If True, log stderr to Prefect logs.
        popen_kwargs: Additional keyword arguments for subprocess.Popen.
    """
    pass


@shell_app.command(name="watch")
@with_cli_exception_handling
async def watch(
    command: str,
    *,
    log_output: Annotated[
        bool,
        cyclopts.Parameter(
            "--log-output", negative="--no-log-output", help="Log output to Prefect."
        ),
    ] = True,
    flow_run_name: Annotated[
        Optional[str],
        cyclopts.Parameter("--flow-run-name", help="Name of the flow run."),
    ] = None,
    flow_name: Annotated[
        str,
        cyclopts.Parameter("--flow-name", help="Name of the flow."),
    ] = "Shell Command",
    stream_stdout: Annotated[
        bool,
        cyclopts.Parameter(
            "--stream-stdout", negative="--no-stream-stdout", help="Stream output."
        ),
    ] = True,
    tag: Annotated[
        Optional[list[str]],
        cyclopts.Parameter("--tag", help="Tags for the flow run (repeatable)."),
    ] = None,
):
    """
    Execute a shell command and observe it as a Prefect flow.
    """
    pass


@shell_app.command(name="serve")
@with_cli_exception_handling
async def serve(
    command: str,
    *,
    flow_name: Annotated[
        str,
        cyclopts.Parameter("--flow-name", help="Name of the flow."),
    ],
    deployment_name: Annotated[
        str,
        cyclopts.Parameter("--deployment-name", help="Name of the deployment."),
    ] = "CLI Runner Deployment",
    deployment_tags: Annotated[
        Optional[list[str]],
        cyclopts.Parameter("--tag", help="Deployment tags (repeatable)."),
    ] = None,
    log_output: Annotated[
        bool,
        cyclopts.Parameter("--log-output", help="Log command output.", show=False),
    ] = True,
    stream_stdout: Annotated[
        bool,
        cyclopts.Parameter(
            "--stream-stdout", negative="--no-stream-stdout", help="Stream output."
        ),
    ] = True,
    cron_schedule: Annotated[
        Optional[str],
        cyclopts.Parameter("--cron-schedule", help="Cron schedule."),
    ] = None,
    timezone: Annotated[
        Optional[str],
        cyclopts.Parameter("--timezone", help="Timezone for the schedule."),
    ] = None,
    concurrency_limit: Annotated[
        Optional[int],
        cyclopts.Parameter("--concurrency-limit", help="Max concurrent flow runs."),
    ] = None,
    run_once: Annotated[
        bool,
        cyclopts.Parameter("--run-once", help="Run once instead of forever."),
    ] = False,
):
    """
    Create and serve a deployment that runs a shell command.
    """
    pass
