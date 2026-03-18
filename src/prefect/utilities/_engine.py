"""Internal engine utilities"""

from collections.abc import Callable
from functools import partial
from typing import TYPE_CHECKING, Any, Union
from uuid import uuid4

from prefect.context import FlowRunContext
from prefect.flows import Flow
from prefect.tasks import Task, TaskRunNameCallbackWithParameters


def dynamic_key_for_task_run(
    context: FlowRunContext, task: "Task[..., Any]", stable: bool = True
) -> Union[int, str]:
    pass


def resolve_custom_flow_run_name(
    flow: "Flow[..., Any]", parameters: dict[str, Any]
) -> str:
    pass


def resolve_custom_task_run_name(
    task: "Task[..., Any]", parameters: dict[str, Any]
) -> str:
    pass


def get_hook_name(hook: Callable[..., Any]) -> str:
    pass
