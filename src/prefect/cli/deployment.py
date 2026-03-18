"""
Deployment command — native cyclopts implementation.

Manage deployments and deployment schedules.
"""

from __future__ import annotations

import json
import sys
import textwrap
import warnings
from asyncio import gather
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Annotated, Any, Optional, TypedDict
from uuid import UUID

import cyclopts
import orjson
import yaml
from rich.pretty import Pretty
from rich.table import Table

import prefect.cli._app as _cli
from prefect.cli._utilities import (
    exit_with_error,
    exit_with_success,
    load_json_key_values,
    with_cli_exception_handling,
)
from prefect.cli.flow_runs_watching import (
    watch_flow_run as watch_flow_run,  # noqa: F811
)
from prefect.client.orchestration import get_client
from prefect.client.schemas.filters import (
    DeploymentFilter,
    FlowFilter,
    FlowFilterId,
    FlowFilterName,
)
from prefect.client.schemas.objects import DeploymentSchedule
from prefect.client.schemas.responses import DeploymentResponse
from prefect.client.schemas.schedules import (
    CronSchedule,
    IntervalSchedule,
    RRuleSchedule,
)
from prefect.exceptions import (
    ObjectNotFound,
    PrefectHTTPStatusError,
)
from prefect.states import Scheduled
from prefect.types._datetime import (
    DateTime,
    create_datetime_instance,
    human_friendly_diff,
    in_local_tz,
    parse_datetime,
    to_datetime_string,
)
from prefect.utilities import urls
from prefect.utilities.collections import listrepr

if TYPE_CHECKING:
    from prefect.client.orchestration import PrefectClient


# -- yaml multiline string presenter --


def _str_presenter(
    dumper: yaml.Dumper | yaml.representer.SafeRepresenter, data: str
) -> yaml.ScalarNode:
    pass


yaml.add_representer(str, _str_presenter)
yaml.representer.SafeRepresenter.add_representer(str, _str_presenter)


# -- apps --

deployment_app: cyclopts.App = cyclopts.App(
    name="deployment",
    alias="deployments",
    help="Manage deployments.",
    version_flags=[],
    help_flags=["--help"],
)

schedule_app: cyclopts.App = cyclopts.App(
    name="schedule",
    help="Manage deployment schedules.",
    version_flags=[],
    help_flags=["--help"],
)
deployment_app.command(schedule_app)


# -- helpers --


def _assert_deployment_name_format(name: str) -> None:
    pass


async def _get_deployment(
    client: PrefectClient, name: str | None, deployment_id: str | None
) -> DeploymentResponse:
    pass


# =============================================================================
# deployment commands
# =============================================================================


@deployment_app.command()
@with_cli_exception_handling
async def inspect(
    name: str,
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
    """View details about a deployment."""
    pass


@deployment_app.command()
@with_cli_exception_handling
async def ls(
    flow_name: Annotated[
        Optional[list[str]],
        cyclopts.Parameter(
            "flow_name",
            help="One or more flow names to filter deployments by.",
        ),
    ] = None,
    *,
    by_created: Annotated[
        bool,
        cyclopts.Parameter(
            "--by-created",
            help="Sort by created time instead of name.",
        ),
    ] = False,
    output: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--output",
            alias="-o",
            help="Specify an output format. Currently supports: json",
        ),
    ] = None,
):
    """View all deployments or deployments for specific flows."""
    pass


@deployment_app.command()
@with_cli_exception_handling
async def run(
    name: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "name",
            help="A deployed flow's name: <FLOW_NAME>/<DEPLOYMENT_NAME>",
        ),
    ] = None,
    *,
    deployment_id: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--id",
            help="A deployment id to search for if no name is given",
        ),
    ] = None,
    job_variables: Annotated[
        Optional[list[str]],
        cyclopts.Parameter(
            "--job-variable",
            help=(
                "A key, value pair (key=value) specifying a flow run job variable. The value will"
                " be interpreted as JSON. May be passed multiple times to specify multiple"
                " job variable values."
            ),
        ),
    ] = None,
    params: Annotated[
        Optional[list[str]],
        cyclopts.Parameter(
            "--param",
            alias="-p",
            help=(
                "A key, value pair (key=value) specifying a flow parameter. The value will"
                " be interpreted as JSON. May be passed multiple times to specify multiple"
                " parameter values."
            ),
        ),
    ] = None,
    multiparams: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--params",
            allow_leading_hyphen=True,
            help=(
                "A mapping of parameters to values. To use a stdin, pass '-'. Any "
                "parameters passed with `--param` will take precedence over these values."
            ),
        ),
    ] = None,
    start_in: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--start-in",
            help=(
                "A human-readable string specifying a time interval to wait before starting"
                " the flow run. E.g. 'in 5 minutes', 'in 1 hour', 'in 2 days'."
            ),
        ),
    ] = None,
    start_at: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--start-at",
            help=(
                "A human-readable string specifying a time to start the flow run. E.g."
                " 'at 5:30pm', 'at 2022-08-01 17:30', 'at 2022-08-01 17:30:00'."
            ),
        ),
    ] = None,
    tags: Annotated[
        Optional[list[str]],
        cyclopts.Parameter(
            "--tag",
            help="Tag(s) to be applied to flow run.",
        ),
    ] = None,
    watch: Annotated[
        bool,
        cyclopts.Parameter(
            "--watch",
            help="Whether to poll the flow run until a terminal state is reached.",
        ),
    ] = False,
    watch_interval: Annotated[
        Optional[int],
        cyclopts.Parameter(
            "--watch-interval",
            help="How often to poll the flow run for state changes (in seconds).",
        ),
    ] = None,
    watch_timeout: Annotated[
        Optional[int],
        cyclopts.Parameter(
            "--watch-timeout",
            help="Timeout for --watch.",
        ),
    ] = None,
    flow_run_name: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--flow-run-name",
            help="Custom name to give the flow run.",
        ),
    ] = None,
):
    """Create a flow run for the given flow and deployment.

    The flow run will be scheduled to run immediately unless `--start-in` or
    `--start-at` is specified. The flow run will not execute until a worker
    starts. To watch the flow run until it reaches a terminal state, use the
    `--watch` flag.
    """
    pass


@deployment_app.command()
@with_cli_exception_handling
async def delete(
    name: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "name",
            help="A deployed flow's name: <FLOW_NAME>/<DEPLOYMENT_NAME>",
        ),
    ] = None,
    *,
    deployment_id: Annotated[
        Optional[UUID],
        cyclopts.Parameter(
            "--id",
            help="A deployment id to search for if no name is given",
        ),
    ] = None,
    _all: Annotated[
        bool,
        cyclopts.Parameter(
            "--all",
            help="Delete all deployments",
        ),
    ] = False,
):
    """Delete a deployment."""
    pass


# =============================================================================
# schedule commands
# =============================================================================


@schedule_app.command(name="create")
@with_cli_exception_handling
async def create_schedule(
    name: str,
    *,
    interval: Annotated[
        Optional[float],
        cyclopts.Parameter(
            "--interval",
            help="An interval to schedule on, specified in seconds",
        ),
    ] = None,
    interval_anchor: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--anchor-date",
            help="The anchor date for an interval schedule",
        ),
    ] = None,
    rrule_string: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--rrule",
            help="Deployment schedule rrule string",
        ),
    ] = None,
    cron_string: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--cron",
            help="Deployment schedule cron string",
        ),
    ] = None,
    cron_day_or: Annotated[
        bool,
        cyclopts.Parameter(
            "--day_or",
            help="Control how croniter handles `day` and `day_of_week` entries",
        ),
    ] = True,
    timezone: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--timezone",
            help="Deployment schedule timezone string e.g. 'America/New_York'",
        ),
    ] = None,
    active: Annotated[
        bool,
        cyclopts.Parameter(
            "--active",
            help="Whether the schedule is active. Defaults to True.",
        ),
    ] = True,
    replace: Annotated[
        bool,
        cyclopts.Parameter(
            "--replace",
            help="Replace the deployment's current schedule(s) with this new schedule.",
        ),
    ] = False,
    assume_yes: Annotated[
        bool,
        cyclopts.Parameter(
            "--accept-yes",
            alias="-y",
            help="Accept the confirmation prompt without prompting",
        ),
    ] = False,
):
    """Create a schedule for a given deployment."""
    pass


@schedule_app.command(name="delete")
@with_cli_exception_handling
async def delete_schedule(
    deployment_name: str,
    schedule_id: UUID,
    *,
    assume_yes: Annotated[
        bool,
        cyclopts.Parameter(
            "--accept-yes",
            alias="-y",
            help="Accept the confirmation prompt without prompting",
        ),
    ] = False,
):
    """Delete a deployment schedule."""
    pass


async def _set_schedule_activation(
    deployment_name: Optional[str],
    schedule_id: Optional[UUID],
    _all: bool,
    activate: bool,
) -> None:
    """Enable or disable deployment schedules for one or all deployments."""
    pass


@schedule_app.command(name="pause")
@with_cli_exception_handling
async def pause_schedule(
    deployment_name: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "deployment_name",
        ),
    ] = None,
    schedule_id: Annotated[
        Optional[UUID],
        cyclopts.Parameter(
            "schedule_id",
        ),
    ] = None,
    *,
    _all: Annotated[
        bool,
        cyclopts.Parameter(
            "--all",
            help="Pause all deployment schedules",
        ),
    ] = False,
):
    """Pause deployment schedules."""
    pass


@schedule_app.command(name="resume")
@with_cli_exception_handling
async def resume_schedule(
    deployment_name: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "deployment_name",
        ),
    ] = None,
    schedule_id: Annotated[
        Optional[UUID],
        cyclopts.Parameter(
            "schedule_id",
        ),
    ] = None,
    *,
    _all: Annotated[
        bool,
        cyclopts.Parameter(
            "--all",
            help="Resume all deployment schedules",
        ),
    ] = False,
):
    """Resume deployment schedules."""
    pass


@schedule_app.command(name="ls")
@with_cli_exception_handling
async def list_schedules(
    deployment_name: str,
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
    """View all schedules for a deployment."""
    pass


@schedule_app.command(name="clear")
@with_cli_exception_handling
async def clear_schedules(
    deployment_name: str,
    *,
    assume_yes: Annotated[
        bool,
        cyclopts.Parameter(
            "--accept-yes",
            alias="-y",
            help="Accept the confirmation prompt without prompting",
        ),
    ] = False,
):
    """Clear all schedules for a deployment."""
    pass
