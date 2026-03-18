"""
Access attributes of the current task run dynamically.

Note that if a task run cannot be discovered, all attributes will return empty values.

You can mock the runtime attributes for testing purposes by setting environment variables
prefixed with `PREFECT__RUNTIME__TASK_RUN`.

Available attributes:
    - `id`: the task run's unique ID
    - `name`: the name of the task run
    - `tags`: the task run's set of tags
    - `parameters`: the parameters the task was called with
    - `run_count`: the number of times this task run has been run
    - `task_name`: the name of the task
"""

from __future__ import annotations

import os
from typing import Any, Callable

from prefect.context import TaskRunContext
from prefect.settings import get_current_settings

__all__ = [
    "id",
    "tags",
    "name",
    "parameters",
    "run_count",
    "task_name",
    "api_url",
    "ui_url",
]


type_cast: dict[
    type[bool] | type[int] | type[float] | type[str] | type[None], Callable[[Any], Any]
] = {
    bool: lambda x: x.lower() == "true",
    int: int,
    float: float,
    str: str,
    # for optional defined attributes, when real value is NoneType, use str
    type(None): str,
}


def __getattr__(name: str) -> Any:
    """
    Attribute accessor for this submodule; note that imports also work with this:

        from prefect.runtime.task_run import id
    """
    pass


def __dir__() -> list[str]:
    pass


def get_id() -> str | None:
    pass


def get_tags() -> list[str]:
    pass


def get_run_count() -> int:
    pass


def get_name() -> str | None:
    pass


def get_task_name() -> str | None:
    pass


def get_parameters() -> dict[str, Any]:
    pass


def get_task_run_api_url() -> str | None:
    pass


def get_task_run_ui_url() -> str | None:
    pass


FIELDS: dict[str, Callable[[], Any | None]] = {
    "id": get_id,
    "tags": get_tags,
    "name": get_name,
    "parameters": get_parameters,
    "run_count": get_run_count,
    "task_name": get_task_name,
    "api_url": get_task_run_api_url,
    "ui_url": get_task_run_ui_url,
}
