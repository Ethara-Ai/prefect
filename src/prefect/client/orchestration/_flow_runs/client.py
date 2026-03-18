from __future__ import annotations

from collections.abc import Iterable
from typing import TYPE_CHECKING, Any

import httpx
from typing_extensions import TypeVar

from prefect.client.orchestration.base import BaseAsyncClient, BaseClient
from prefect.exceptions import ObjectNotFound

T = TypeVar("T")
R = TypeVar("R", infer_variance=True)

if TYPE_CHECKING:
    from uuid import UUID

    from prefect.client.schemas import FlowRun, OrchestrationResult
    from prefect.client.schemas.filters import (
        DeploymentFilter,
        FlowFilter,
        FlowRunFilter,
        TaskRunFilter,
        WorkPoolFilter,
        WorkQueueFilter,
    )
    from prefect.client.schemas.objects import (
        FlowRunInput,
        FlowRunPolicy,
    )
    from prefect.client.schemas.sorting import (
        FlowRunSort,
    )
    from prefect.flows import Flow as FlowObject
    from prefect.states import State
    from prefect.types import KeyValueLabelsField


class FlowRunClient(BaseClient):
    def create_flow_run(
        self,
        flow: "FlowObject[Any, R]",
        name: str | None = None,
        parameters: dict[str, Any] | None = None,
        context: dict[str, Any] | None = None,
        tags: "Iterable[str] | None" = None,
        parent_task_run_id: "UUID | None" = None,
        state: "State[R] | None" = None,
        work_pool_name: str | None = None,
        work_queue_name: str | None = None,
        job_variables: dict[str, Any] | None = None,
    ) -> "FlowRun":
        """
        Create a flow run for a flow.

        Args:
            flow: The flow model to create the flow run for
            name: An optional name for the flow run
            parameters: Parameter overrides for this flow run.
            context: Optional run context data
            tags: a list of tags to apply to this flow run
            parent_task_run_id: if a subflow run is being created, the placeholder task
                run identifier in the parent flow
            state: The initial state for the run. If not provided, defaults to
                `Pending`.
            work_pool_name: The name of the work pool to run the flow run in.
            work_queue_name: The name of the work queue to place the flow run in.
            job_variables: The job variables to use when setting up flow run infrastructure.

        Raises:
            httpx.RequestError: if the Prefect API does not successfully create a run for any reason

        Returns:
            The flow run model
        """
        pass

    def update_flow_run(
        self,
        flow_run_id: "UUID",
        flow_version: str | None = None,
        parameters: dict[str, Any] | None = None,
        name: str | None = None,
        tags: "Iterable[str] | None" = None,
        empirical_policy: "FlowRunPolicy | None" = None,
        infrastructure_pid: str | None = None,
        job_variables: dict[str, Any] | None = None,
    ) -> httpx.Response:
        """
        Update a flow run's details.

        Args:
            flow_run_id: The identifier for the flow run to update.
            flow_version: A new version string for the flow run.
            parameters: A dictionary of parameter values for the flow run. This will not
                be merged with any existing parameters.
            name: A new name for the flow run.
            empirical_policy: A new flow run orchestration policy. This will not be
                merged with any existing policy.
            tags: An iterable of new tags for the flow run. These will not be merged with
                any existing tags.
            infrastructure_pid: The id of flow run as returned by an
                infrastructure block.

        Returns:
            an `httpx.Response` object from the PATCH request
        """
        pass

    def delete_flow_run(
        self,
        flow_run_id: "UUID",
    ) -> None:
        """
        Delete a flow run by UUID.

        Args:
            flow_run_id: The flow run UUID of interest.
        Raises:
            ObjectNotFound: If request returns 404
            httpx.RequestError: If requests fails
        """
        pass

    def read_flow_run(self, flow_run_id: "UUID") -> "FlowRun":
        """
        Query the Prefect API for a flow run by id.

        Args:
            flow_run_id: the flow run ID of interest

        Returns:
            a Flow Run model representation of the flow run
        """
        pass

    def resume_flow_run(
        self, flow_run_id: "UUID", run_input: dict[str, Any] | None = None
    ) -> "OrchestrationResult[Any]":
        """
        Resumes a paused flow run.

        Args:
            flow_run_id: the flow run ID of interest
            run_input: the input to resume the flow run with

        Returns:
            an OrchestrationResult model representation of state orchestration output
        """
        pass

    def read_flow_runs(
        self,
        *,
        flow_filter: "FlowFilter | None" = None,
        flow_run_filter: "FlowRunFilter | None" = None,
        task_run_filter: "TaskRunFilter | None" = None,
        deployment_filter: "DeploymentFilter | None" = None,
        work_pool_filter: "WorkPoolFilter | None" = None,
        work_queue_filter: "WorkQueueFilter | None" = None,
        sort: "FlowRunSort | None" = None,
        limit: int | None = None,
        offset: int = 0,
    ) -> "list[FlowRun]":
        """
        Query the Prefect API for flow runs. Only flow runs matching all criteria will
        be returned.

        Args:
            flow_filter: filter criteria for flows
            flow_run_filter: filter criteria for flow runs
            task_run_filter: filter criteria for task runs
            deployment_filter: filter criteria for deployments
            work_pool_filter: filter criteria for work pools
            work_queue_filter: filter criteria for work pool queues
            sort: sort criteria for the flow runs
            limit: maximum number of flow runs to return. When `None`, the server
                applies `PREFECT_API_DEFAULT_LIMIT` (200 by default).
            offset: an offset for the flow run query.

        Returns:
            a list of Flow Run model representations
                of the flow runs
        """
        pass

    def count_flow_runs(
        self,
        *,
        flow_filter: "FlowFilter | None" = None,
        flow_run_filter: "FlowRunFilter | None" = None,
        task_run_filter: "TaskRunFilter | None" = None,
        deployment_filter: "DeploymentFilter | None" = None,
        work_pool_filter: "WorkPoolFilter | None" = None,
        work_queue_filter: "WorkQueueFilter | None" = None,
    ) -> int:
        """
        Returns the count of flow runs matching all criteria for flow runs.

        Args:
            flow_filter: filter criteria for flows
            flow_run_filter: filter criteria for flow runs
            task_run_filter: filter criteria for task runs
            deployment_filter: filter criteria for deployments
            work_pool_filter: filter criteria for work pools
            work_queue_filter: filter criteria for work pool queues

        Returns:
            count of flow runs
        """
        pass

    def set_flow_run_state(
        self,
        flow_run_id: "UUID | str",
        state: "State[T]",
        force: bool = False,
    ) -> "OrchestrationResult[T]":
        """
        Set the state of a flow run.

        Args:
            flow_run_id: the id of the flow run
            state: the state to set
            force: if True, disregard orchestration logic when setting the state,
                forcing the Prefect API to accept the state

        Returns:
            an OrchestrationResult model representation of state orchestration output
        """
        pass

    def read_flow_run_states(self, flow_run_id: "UUID") -> "list[State]":
        """
        Query for the states of a flow run

        Args:
            flow_run_id: the id of the flow run

        Returns:
            a list of State model representations
                of the flow run states
        """
        pass

    def set_flow_run_name(self, flow_run_id: "UUID", name: str) -> httpx.Response:
        pass

    def create_flow_run_input(
        self, flow_run_id: "UUID", key: str, value: str, sender: str | None = None
    ) -> None:
        """
        Creates a flow run input.

        Args:
            flow_run_id: The flow run id.
            key: The input key.
            value: The input value.
            sender: The sender of the input.
        """
        pass

    def filter_flow_run_input(
        self, flow_run_id: "UUID", key_prefix: str, limit: int, exclude_keys: "set[str]"
    ) -> "list[FlowRunInput]":
        pass

    def read_flow_run_input(self, flow_run_id: "UUID", key: str) -> str:
        """
        Reads a flow run input.

        Args:
            flow_run_id: The flow run id.
            key: The input key.
        """
        pass

    def delete_flow_run_input(self, flow_run_id: "UUID", key: str) -> None:
        """
        Deletes a flow run input.

        Args:
            flow_run_id: The flow run id.
            key: The input key.
        """
        pass

    def update_flow_run_labels(
        self, flow_run_id: "UUID", labels: "KeyValueLabelsField"
    ) -> None:
        """
        Updates the labels of a flow run.
        """
        pass


class FlowRunAsyncClient(BaseAsyncClient):
    async def create_flow_run(
        self,
        flow: "FlowObject[Any, R]",
        name: str | None = None,
        parameters: dict[str, Any] | None = None,
        context: dict[str, Any] | None = None,
        tags: "Iterable[str] | None" = None,
        parent_task_run_id: "UUID | None" = None,
        state: "State[R] | None" = None,
        work_pool_name: str | None = None,
        work_queue_name: str | None = None,
        job_variables: dict[str, Any] | None = None,
    ) -> "FlowRun":
        """
        Create a flow run for a flow.

        Args:
            flow: The flow model to create the flow run for
            name: An optional name for the flow run
            parameters: Parameter overrides for this flow run.
            context: Optional run context data
            tags: a list of tags to apply to this flow run
            parent_task_run_id: if a subflow run is being created, the placeholder task
                run identifier in the parent flow
            state: The initial state for the run. If not provided, defaults to
                `Pending`.
            work_pool_name: The name of the work pool to run the flow run in.
            work_queue_name: The name of the work queue to place the flow run in.
            job_variables: The job variables to use when setting up flow run infrastructure.

        Raises:
            httpx.RequestError: if the Prefect API does not successfully create a run for any reason

        Returns:
            The flow run model
        """
        pass

    async def update_flow_run(
        self,
        flow_run_id: "UUID",
        flow_version: str | None = None,
        parameters: dict[str, Any] | None = None,
        name: str | None = None,
        tags: "Iterable[str] | None" = None,
        empirical_policy: "FlowRunPolicy | None" = None,
        infrastructure_pid: str | None = None,
        job_variables: dict[str, Any] | None = None,
    ) -> httpx.Response:
        """
        Update a flow run's details.

        Args:
            flow_run_id: The identifier for the flow run to update.
            flow_version: A new version string for the flow run.
            parameters: A dictionary of parameter values for the flow run. This will not
                be merged with any existing parameters.
            name: A new name for the flow run.
            empirical_policy: A new flow run orchestration policy. This will not be
                merged with any existing policy.
            tags: An iterable of new tags for the flow run. These will not be merged with
                any existing tags.
            infrastructure_pid: The id of flow run as returned by an
                infrastructure block.

        Returns:
            an `httpx.Response` object from the PATCH request
        """
        pass

    async def delete_flow_run(
        self,
        flow_run_id: "UUID",
    ) -> None:
        """
        Delete a flow run by UUID.

        Args:
            flow_run_id: The flow run UUID of interest.
        Raises:
            ObjectNotFound: If request returns 404
            httpx.RequestError: If requests fails
        """
        pass

    async def read_flow_run(self, flow_run_id: "UUID") -> "FlowRun":
        """
        Query the Prefect API for a flow run by id.

        Args:
            flow_run_id: the flow run ID of interest

        Returns:
            a Flow Run model representation of the flow run
        """
        pass

    async def resume_flow_run(
        self, flow_run_id: "UUID", run_input: dict[str, Any] | None = None
    ) -> "OrchestrationResult[Any]":
        """
        Resumes a paused flow run.

        Args:
            flow_run_id: the flow run ID of interest
            run_input: the input to resume the flow run with

        Returns:
            an OrchestrationResult model representation of state orchestration output
        """
        pass

    async def read_flow_runs(
        self,
        *,
        flow_filter: "FlowFilter | None" = None,
        flow_run_filter: "FlowRunFilter | None" = None,
        task_run_filter: "TaskRunFilter | None" = None,
        deployment_filter: "DeploymentFilter | None" = None,
        work_pool_filter: "WorkPoolFilter | None" = None,
        work_queue_filter: "WorkQueueFilter | None" = None,
        sort: "FlowRunSort | None" = None,
        limit: int | None = None,
        offset: int = 0,
    ) -> "list[FlowRun]":
        """
        Query the Prefect API for flow runs. Only flow runs matching all criteria will
        be returned.

        Args:
            flow_filter: filter criteria for flows
            flow_run_filter: filter criteria for flow runs
            task_run_filter: filter criteria for task runs
            deployment_filter: filter criteria for deployments
            work_pool_filter: filter criteria for work pools
            work_queue_filter: filter criteria for work pool queues
            sort: sort criteria for the flow runs
            limit: maximum number of flow runs to return. When `None`, the server
                applies `PREFECT_API_DEFAULT_LIMIT` (200 by default).
            offset: an offset for the flow run query.

        Returns:
            a list of Flow Run model representations
                of the flow runs
        """
        pass

    async def count_flow_runs(
        self,
        *,
        flow_filter: "FlowFilter | None" = None,
        flow_run_filter: "FlowRunFilter | None" = None,
        task_run_filter: "TaskRunFilter | None" = None,
        deployment_filter: "DeploymentFilter | None" = None,
        work_pool_filter: "WorkPoolFilter | None" = None,
        work_queue_filter: "WorkQueueFilter | None" = None,
    ) -> int:
        """
        Returns the count of flow runs matching all criteria for flow runs.

        Args:
            flow_filter: filter criteria for flows
            flow_run_filter: filter criteria for flow runs
            task_run_filter: filter criteria for task runs
            deployment_filter: filter criteria for deployments
            work_pool_filter: filter criteria for work pools
            work_queue_filter: filter criteria for work pool queues

        Returns:
            count of flow runs
        """
        pass

    async def set_flow_run_state(
        self,
        flow_run_id: "UUID | str",
        state: "State[T]",
        force: bool = False,
    ) -> "OrchestrationResult[T]":
        """
        Set the state of a flow run.

        Args:
            flow_run_id: the id of the flow run
            state: the state to set
            force: if True, disregard orchestration logic when setting the state,
                forcing the Prefect API to accept the state

        Returns:
            an OrchestrationResult model representation of state orchestration output
        """
        pass

    async def read_flow_run_states(self, flow_run_id: "UUID") -> "list[State]":
        """
        Query for the states of a flow run

        Args:
            flow_run_id: the id of the flow run

        Returns:
            a list of State model representations
                of the flow run states
        """
        pass

    async def set_flow_run_name(self, flow_run_id: "UUID", name: str) -> httpx.Response:
        pass

    async def create_flow_run_input(
        self, flow_run_id: "UUID", key: str, value: str, sender: str | None = None
    ) -> None:
        """
        Creates a flow run input.

        Args:
            flow_run_id: The flow run id.
            key: The input key.
            value: The input value.
            sender: The sender of the input.
        """
        pass

    async def filter_flow_run_input(
        self, flow_run_id: "UUID", key_prefix: str, limit: int, exclude_keys: "set[str]"
    ) -> "list[FlowRunInput]":
        pass

    async def read_flow_run_input(self, flow_run_id: "UUID", key: str) -> str:
        """
        Reads a flow run input.

        Args:
            flow_run_id: The flow run id.
            key: The input key.
        """
        pass

    async def delete_flow_run_input(self, flow_run_id: "UUID", key: str) -> None:
        """
        Deletes a flow run input.

        Args:
            flow_run_id: The flow run id.
            key: The input key.
        """
        pass

    async def update_flow_run_labels(
        self, flow_run_id: "UUID", labels: "KeyValueLabelsField"
    ) -> None:
        """
        Updates the labels of a flow run.
        """
        pass
