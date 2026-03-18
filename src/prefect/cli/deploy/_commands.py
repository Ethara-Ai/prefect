"""
Deploy command — native cyclopts implementation.

Reuses all business logic from prefect.cli.deploy.* modules, threading
`console` and `is_interactive` as parameters.
"""

from __future__ import annotations

from pathlib import Path
from typing import Annotated, Any

import cyclopts
from rich.prompt import Prompt
from rich.table import Table

import prefect
import prefect.cli._app as _cli
from prefect.cli._utilities import (
    exit_with_error,
    with_cli_exception_handling,
)
from prefect.client.schemas.objects import ConcurrencyLimitConfig

deploy_app: cyclopts.App = cyclopts.App(
    name="deploy",
    help="Create and manage deployments.",
    version_flags=[],
    help_flags=["--help"],
)


@deploy_app.command(name="init")
@with_cli_exception_handling
async def init(
    *,
    name: Annotated[
        str | None,
        cyclopts.Parameter("--name", help="The name to give the project."),
    ] = None,
    recipe: Annotated[
        str | None,
        cyclopts.Parameter("--recipe", help="The recipe to use for the project."),
    ] = None,
    fields: Annotated[
        list[str] | None,
        cyclopts.Parameter(
            "--field",
            alias="-f",
            help=(
                "One or more fields to pass to the recipe (e.g., image_name) in the"
                " format of key=value."
            ),
        ),
    ] = None,
):
    """Initialize a Prefect project."""
    pass


@deploy_app.default
@with_cli_exception_handling
async def deploy(
    entrypoint: Annotated[
        str | None,
        cyclopts.Parameter(
            show=False,
            help=(
                "The path to a flow entrypoint within a project, in the form of"
                " `./path/to/file.py:flow_func_name`"
            ),
        ),
    ] = None,
    *,
    names: Annotated[
        list[str] | None,
        cyclopts.Parameter(
            "--name",
            alias="-n",
            help=(
                "The name to give the deployment. Can be a pattern. Examples:"
                " 'my-deployment', 'my-flow/my-deployment', 'my-deployment-*',"
                " '*-flow-name/deployment*'"
            ),
        ),
    ] = None,
    description: Annotated[
        str | None,
        cyclopts.Parameter(
            "--description",
            alias="-d",
            help=(
                "The description to give the deployment. If not provided, the"
                " description will be populated from the flow's description."
            ),
        ),
    ] = None,
    version_type: Annotated[
        str | None,
        cyclopts.Parameter(
            "--version-type",
            help="The type of version to use for this deployment.",
        ),
    ] = None,
    version: Annotated[
        str | None,
        cyclopts.Parameter("--version", help="A version to give the deployment."),
    ] = None,
    tags: Annotated[
        list[str] | None,
        cyclopts.Parameter(
            "--tag",
            alias="-t",
            help=(
                "One or more optional tags to apply to the deployment. Note: tags are"
                " used only for organizational purposes. For delegating work to"
                " workers, use the --work-queue flag."
            ),
        ),
    ] = None,
    concurrency_limit: Annotated[
        int | None,
        cyclopts.Parameter(
            "--concurrency-limit",
            help="The maximum number of concurrent runs for this deployment.",
        ),
    ] = None,
    concurrency_limit_collision_strategy: Annotated[
        str | None,
        cyclopts.Parameter(
            "--collision-strategy",
            help=(
                "Configure the behavior for runs once the concurrency limit is"
                " reached. Falls back to `ENQUEUE` if unset."
            ),
        ),
    ] = None,
    work_pool_name: Annotated[
        str | None,
        cyclopts.Parameter(
            "--pool",
            alias="-p",
            help="The work pool that will handle this deployment's runs.",
        ),
    ] = None,
    work_queue_name: Annotated[
        str | None,
        cyclopts.Parameter(
            "--work-queue",
            alias="-q",
            help=(
                "The work queue that will handle this deployment's runs. It will be"
                " created if it doesn't already exist. Defaults to `None`."
            ),
        ),
    ] = None,
    job_variables: Annotated[
        list[str] | None,
        cyclopts.Parameter(
            "--job-variable",
            json_list=False,
            help=(
                "One or more job variable overrides for the work pool provided in the"
                " format of key=value string or a JSON object"
            ),
        ),
    ] = None,
    cron: Annotated[
        list[str] | None,
        cyclopts.Parameter(
            "--cron",
            help=(
                "A cron string that will be used to set a CronSchedule on the"
                " deployment."
            ),
        ),
    ] = None,
    interval: Annotated[
        list[int] | None,
        cyclopts.Parameter(
            "--interval",
            help=(
                "An integer specifying an interval (in seconds) that will be used to"
                " set an IntervalSchedule on the deployment."
            ),
        ),
    ] = None,
    interval_anchor: Annotated[
        str | None,
        cyclopts.Parameter(
            "--anchor-date",
            help="The anchor date for all interval schedules",
        ),
    ] = None,
    rrule: Annotated[
        list[str] | None,
        cyclopts.Parameter(
            "--rrule",
            help=(
                "An RRule that will be used to set an RRuleSchedule on the deployment."
            ),
        ),
    ] = None,
    timezone: Annotated[
        str | None,
        cyclopts.Parameter(
            "--timezone",
            help="Deployment schedule timezone string e.g. 'America/New_York'",
        ),
    ] = None,
    trigger: Annotated[
        list[str] | None,
        cyclopts.Parameter(
            "--trigger",
            json_list=False,
            help=(
                "Specifies a trigger for the deployment. The value can be a json"
                " string or path to `.yaml`/`.json` file. This flag can be used"
                " multiple times."
            ),
        ),
    ] = None,
    param: Annotated[
        list[str] | None,
        cyclopts.Parameter(
            "--param",
            help=(
                "An optional parameter override, values are parsed as JSON strings"
                " e.g. --param question=ultimate --param answer=42"
            ),
        ),
    ] = None,
    params: Annotated[
        str | None,
        cyclopts.Parameter(
            "--params",
            help=(
                "An optional parameter override in a JSON string format e.g."
                ' --params=\'{"question": "ultimate", "answer": 42}\''
            ),
        ),
    ] = None,
    enforce_parameter_schema: Annotated[
        bool,
        cyclopts.Parameter(
            "--enforce-parameter-schema",
            help=(
                "Whether to enforce the parameter schema on this deployment. If set to"
                " True, any parameters passed to this deployment must match the"
                " signature of the flow."
            ),
        ),
    ] = True,
    deploy_all: Annotated[
        bool,
        cyclopts.Parameter(
            "--all",
            help=(
                "Deploy all flows in the project. If a flow name or entrypoint is also"
                " provided, this flag will be ignored."
            ),
        ),
    ] = False,
    prefect_file: Annotated[
        Path,
        cyclopts.Parameter(
            "--prefect-file",
            help="Specify a custom path to a prefect.yaml file",
        ),
    ] = Path("prefect.yaml"),
    sla: Annotated[
        list[str] | None,
        cyclopts.Parameter(
            "--sla",
            json_list=False,
            help=(
                "Experimental: One or more SLA configurations for the deployment. May"
                " be removed or modified at any time. Currently only supported on"
                " Prefect Cloud."
            ),
        ),
    ] = None,
):
    """Create and update deployments."""
    pass
