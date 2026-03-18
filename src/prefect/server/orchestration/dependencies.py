"""
Injected orchestration dependencies
"""

from __future__ import annotations

from contextlib import contextmanager
from typing import Any, Awaitable, Callable, TypedDict, cast

from packaging.version import Version

from prefect.server.orchestration.policies import (
    FlowRunOrchestrationPolicy,
    TaskRunOrchestrationPolicy,
)

TaskRunPolicyProvider = Callable[[], Awaitable[type[TaskRunOrchestrationPolicy]]]
FlowRunPolicyProvider = Callable[[], Awaitable[type[FlowRunOrchestrationPolicy]]]
ParameterProvider = Callable[[], Awaitable[dict[str, Any]]]


class OrchestrationDependencies(TypedDict):
    task_policy_provider: TaskRunPolicyProvider | None
    flow_policy_provider: FlowRunPolicyProvider | None
    task_orchestration_parameters_provider: ParameterProvider | None
    flow_orchestration_parameters_provider: ParameterProvider | None


ORCHESTRATION_DEPENDENCIES: OrchestrationDependencies = {
    "task_policy_provider": None,
    "flow_policy_provider": None,
    "task_orchestration_parameters_provider": None,
    "flow_orchestration_parameters_provider": None,
}

WORKER_VERSIONS_THAT_MANAGE_DEPLOYMENT_CONCURRENCY = {
    "3.0.0rc20",
    "3.0.0",
    "3.0.1",
    "3.0.2",
    "3.0.3",
}

MIN_CLIENT_VERSION_FOR_CONCURRENCY_LIMIT_LEASING = Version("3.4.11")


async def provide_task_policy() -> type[TaskRunOrchestrationPolicy]:
    pass


async def provide_flow_policy() -> type[FlowRunOrchestrationPolicy]:
    pass


async def provide_task_orchestration_parameters() -> dict[str, Any]:
    pass


async def provide_flow_orchestration_parameters() -> dict[str, Any]:
    pass


@contextmanager
def temporary_task_policy(tmp_task_policy: type[TaskRunOrchestrationPolicy]):
    pass


@contextmanager
def temporary_flow_policy(tmp_flow_policy: type[FlowRunOrchestrationPolicy]):
    pass


@contextmanager
def temporary_task_orchestration_parameters(
    tmp_orchestration_parameters: dict[str, Any],
):
    pass


@contextmanager
def temporary_flow_orchestration_parameters(
    tmp_orchestration_parameters: dict[str, Any],
):
    pass
