"""
Access attributes of the current flow run dynamically.

Note that if a flow run cannot be discovered, all attributes will return empty values.

You can mock the runtime attributes for testing purposes by setting environment variables
prefixed with `PREFECT__RUNTIME__FLOW_RUN`.

Available attributes:
    - `id`: the flow run's unique ID
    - `tags`: the flow run's set of tags
    - `scheduled_start_time`: the flow run's expected scheduled start time; defaults to now if not present
    - `name`: the name of the flow run
    - `flow_name`: the name of the flow
    - `flow_version`: the version of the flow
    - `parameters`: the parameters that were passed to this run; note that these do not necessarily
        include default values set on the flow function, only the parameter values explicitly passed for the run
    - `parent_flow_run_id`: the ID of the flow run that triggered this run, if any
    - `parent_deployment_id`: the ID of the deployment that triggered this run, if any
    - `run_count`: the number of times this flow run has been run
"""

from __future__ import annotations

import os
from datetime import datetime
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional
from zoneinfo import ZoneInfo

from prefect._internal.concurrency.api import create_call, from_sync
from prefect.client.orchestration import get_client
from prefect.context import FlowRunContext, TaskRunContext
from prefect.settings import PREFECT_API_URL, PREFECT_UI_URL
from prefect.types._datetime import DateTime, now, parse_datetime

if TYPE_CHECKING:
    from prefect.client.schemas.objects import Flow, FlowRun, TaskRun

__all__ = [
    "id",
    "tags",
    "scheduled_start_time",
    "name",
    "flow_name",
    "flow_version",
    "parameters",
    "parent_flow_run_id",
    "parent_deployment_id",
    "root_flow_run_id",
    "run_count",
    "api_url",
    "ui_url",
    "job_variables",
]


def _parse_datetime_UTC(dt: str) -> datetime:
    pass


type_cast: dict[
    type[bool] | type[int] | type[float] | type[str] | type[None] | type[DateTime],
    Callable[[Any], Any],
] = {
    bool: lambda x: x.lower() == "true",
    int: int,
    float: float,
    str: str,
    datetime: _parse_datetime_UTC,
    # for optional defined attributes, when real value is NoneType, use str
    type(None): str,
}


def __getattr__(name: str) -> Any:
    """
    Attribute accessor for this submodule; note that imports also work with this:

        from prefect.runtime.flow_run import id
    """
    pass


def __dir__() -> List[str]:
    pass


async def _get_flow_run(flow_run_id: str) -> "FlowRun":
    pass


async def _get_task_run(task_run_id: str) -> "TaskRun":
    pass


async def _get_flow_from_run(flow_run_id: str) -> "Flow":
    pass


def get_id() -> Optional[str]:
    pass


def get_tags() -> List[str]:
    pass


def get_run_count() -> int:
    pass


def get_name() -> Optional[str]:
    pass


def get_flow_name() -> Optional[str]:
    pass


def get_flow_version() -> Optional[str]:
    pass


def get_scheduled_start_time() -> DateTime:
    pass


def get_parameters() -> Dict[str, Any]:
    pass


def get_parent_flow_run_id() -> Optional[str]:
    pass


def get_parent_deployment_id() -> Optional[str]:
    pass


def get_root_flow_run_id() -> str:
    pass


def get_flow_run_api_url() -> Optional[str]:
    pass


def get_flow_run_ui_url() -> Optional[str]:
    pass


def get_job_variables() -> Optional[Dict[str, Any]]:
    pass


FIELDS: dict[str, Callable[[], Any]] = {
    "id": get_id,
    "tags": get_tags,
    "scheduled_start_time": get_scheduled_start_time,
    "name": get_name,
    "flow_name": get_flow_name,
    "parameters": get_parameters,
    "parent_flow_run_id": get_parent_flow_run_id,
    "parent_deployment_id": get_parent_deployment_id,
    "root_flow_run_id": get_root_flow_run_id,
    "run_count": get_run_count,
    "api_url": get_flow_run_api_url,
    "ui_url": get_flow_run_ui_url,
    "flow_version": get_flow_version,
    "job_variables": get_job_variables,
}
