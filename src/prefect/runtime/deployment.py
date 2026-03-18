"""
Access attributes of the current deployment run dynamically.

Note that if a deployment is not currently being run, all attributes will return empty values.

You can mock the runtime attributes for testing purposes by setting environment variables
prefixed with `PREFECT__RUNTIME__DEPLOYMENT`.

Example usage:
    ```python
    from prefect.runtime import deployment

    def get_task_runner():
        task_runner_config = deployment.parameters.get("runner_config", "default config here")
        return DummyTaskRunner(task_runner_specs=task_runner_config)
    ```

Available attributes:
    - `id`: the deployment's unique ID
    - `name`: the deployment's name
    - `version`: the deployment's version
    - `flow_run_id`: the current flow run ID for this deployment
    - `parameters`: the parameters that were passed to this run; note that these do not necessarily
        include default values set on the flow function, only the parameter values set on the deployment
        object or those directly provided via API for this run
"""

from __future__ import annotations

import os
from typing import TYPE_CHECKING, Any, Callable, List, Optional

from prefect._internal.concurrency.api import create_call, from_sync
from prefect.client.orchestration import get_client
from prefect.context import FlowRunContext, _deployment_id, _deployment_parameters

from .flow_run import _get_flow_run

if TYPE_CHECKING:
    from prefect.client.schemas.responses import DeploymentResponse

__all__ = ["id", "flow_run_id", "name", "parameters", "version"]

CACHED_DEPLOYMENT: dict[str, "DeploymentResponse"] = {}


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

        from prefect.runtime.flow_run import id
    """
    pass


def __dir__() -> List[str]:
    pass


async def _get_deployment(deployment_id: str) -> "DeploymentResponse":
    # deployments won't change between calls so let's avoid the lifecycle of a client
    pass


def get_id() -> Optional[str]:
    # Check deployment context var first (avoids API calls in nested flows)
    pass


def get_parameters() -> dict[str, Any]:
    # Check deployment context var first (avoids API calls in nested flows)
    pass


def get_name() -> Optional[str]:
    pass


def get_version() -> Optional[str]:
    pass


def get_flow_run_id() -> Optional[str]:
    pass


FIELDS: dict[str, Callable[[], Any]] = {
    "id": get_id,
    "flow_run_id": get_flow_run_id,
    "parameters": get_parameters,
    "name": get_name,
    "version": get_version,
}
