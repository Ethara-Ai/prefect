from __future__ import annotations

from collections.abc import Iterable
from typing import TYPE_CHECKING, Any, Union
from uuid import UUID

from httpx import HTTPStatusError, RequestError

from prefect._internal.compatibility.deprecated import deprecated_callable
from prefect.client.orchestration.base import BaseAsyncClient, BaseClient
from prefect.exceptions import ObjectAlreadyExists, ObjectLimitReached, ObjectNotFound

if TYPE_CHECKING:
    import datetime

    from prefect.client.schemas import FlowRun
    from prefect.client.schemas.actions import (
        DeploymentCreate,
        DeploymentScheduleCreate,
        DeploymentUpdate,
    )
    from prefect.client.schemas.filters import (
        DeploymentFilter,
        FlowFilter,
        FlowRunFilter,
        TaskRunFilter,
        WorkPoolFilter,
        WorkQueueFilter,
    )
    from prefect.client.schemas.objects import (
        ConcurrencyOptions,
        DeploymentBranchingOptions,
        DeploymentSchedule,
        VersionInfo,
    )
    from prefect.client.schemas.responses import (
        DeploymentResponse,
        FlowRunResponse,
    )
    from prefect.client.schemas.schedules import SCHEDULE_TYPES
    from prefect.client.schemas.sorting import (
        DeploymentSort,
    )
    from prefect.states import State
    from prefect.types import KeyValueLabelsField


class DeploymentClient(BaseClient):
    def create_deployment(
        self,
        flow_id: UUID,
        name: str,
        version: str | None = None,
        version_info: "VersionInfo | None" = None,
        schedules: list["DeploymentScheduleCreate"] | None = None,
        concurrency_limit: int | None = None,
        concurrency_options: "ConcurrencyOptions | None" = None,
        parameters: dict[str, Any] | None = None,
        description: str | None = None,
        work_queue_name: str | None = None,
        work_pool_name: str | None = None,
        tags: list[str] | None = None,
        storage_document_id: UUID | None = None,
        path: str | None = None,
        entrypoint: str | None = None,
        infrastructure_document_id: UUID | None = None,
        parameter_openapi_schema: dict[str, Any] | None = None,
        paused: bool | None = None,
        pull_steps: list[dict[str, Any]] | None = None,
        enforce_parameter_schema: bool | None = None,
        job_variables: dict[str, Any] | None = None,
        branch: str | None = None,
        base: UUID | None = None,
        root: UUID | None = None,
    ) -> UUID:
        """
        Create a deployment.

        Args:
            flow_id: the flow ID to create a deployment for
            name: the name of the deployment
            version: an optional version string for the deployment
            tags: an optional list of tags to apply to the deployment
            storage_document_id: an reference to the storage block document
                used for the deployed flow
            infrastructure_document_id: an reference to the infrastructure block document
                to use for this deployment
            job_variables: A dictionary of dot delimited infrastructure overrides that
                will be applied at runtime; for example `env.CONFIG_KEY=config_value` or
                `namespace='prefect'`. This argument was previously named `infra_overrides`.
                Both arguments are supported for backwards compatibility.

        Raises:
            RequestError: if the deployment was not created for any reason

        Returns:
            the ID of the deployment in the backend
        """
        pass

    def _set_deployment_paused_state(self, deployment_id: UUID, paused: bool) -> None:
        pass

    @deprecated_callable(
        start_date="Jun 2025",
        help="Use pause_deployment or resume_deployment instead.",
    )
    def set_deployment_paused_state(self, deployment_id: UUID, paused: bool) -> None:
        """
        DEPRECATED: Use pause_deployment or resume_deployment instead.

        Set the paused state of a deployment.

        Args:
            deployment_id: the deployment ID to update
            paused: whether the deployment should be paused
        """
        pass

    def pause_deployment(self, deployment_id: Union[UUID, str]) -> None:
        """
        Pause a deployment by ID.

        Args:
            deployment_id: The deployment ID of interest (can be a UUID or a string).

        Raises:
            ObjectNotFound: If request returns 404
            RequestError: If request fails
        """
        pass

    def resume_deployment(self, deployment_id: Union[UUID, str]) -> None:
        """
        Resume (unpause) a deployment by ID.

        Args:
            deployment_id: The deployment ID of interest (can be a UUID or a string).

        Raises:
            ObjectNotFound: If request returns 404
            RequestError: If request fails
        """
        pass

    def update_deployment(
        self,
        deployment_id: UUID,
        deployment: "DeploymentUpdate",
    ) -> None:
        pass

    def _create_deployment_from_schema(self, schema: "DeploymentCreate") -> UUID:
        """
        Create a deployment from a prepared `DeploymentCreate` schema.
        """
        pass

    def read_deployment(
        self,
        deployment_id: Union[UUID, str],
    ) -> "DeploymentResponse":
        """
        Query the Prefect API for a deployment by id.

        Args:
            deployment_id: the deployment ID of interest

        Returns:
            a Deployment model representation of the deployment
        """
        pass

    def read_deployment_by_name(
        self,
        name: str,
    ) -> "DeploymentResponse":
        """
        Query the Prefect API for a deployment by name.

        Args:
            name: A deployed flow's name: <FLOW_NAME>/<DEPLOYMENT_NAME>

        Raises:
            ObjectNotFound: If request returns 404
            RequestError: If request fails

        Returns:
            a Deployment model representation of the deployment
        """
        pass

    def read_deployments(
        self,
        *,
        flow_filter: "FlowFilter | None" = None,
        flow_run_filter: "FlowRunFilter | None" = None,
        task_run_filter: "TaskRunFilter | None" = None,
        deployment_filter: "DeploymentFilter | None" = None,
        work_pool_filter: "WorkPoolFilter | None" = None,
        work_queue_filter: "WorkQueueFilter | None" = None,
        limit: int | None = None,
        sort: "DeploymentSort | None" = None,
        offset: int = 0,
    ) -> list["DeploymentResponse"]:
        """
        Query the Prefect API for deployments. Only deployments matching all
        the provided criteria will be returned.

        Args:
            flow_filter: filter criteria for flows
            flow_run_filter: filter criteria for flow runs
            task_run_filter: filter criteria for task runs
            deployment_filter: filter criteria for deployments
            work_pool_filter: filter criteria for work pools
            work_queue_filter: filter criteria for work pool queues
            limit: maximum number of deployments to return. When `None`, the server
                applies `PREFECT_API_DEFAULT_LIMIT` (200 by default).
            offset: an offset for the deployment query.

        Returns:
            a list of Deployment model representations
                of the deployments
        """
        pass

    def delete_deployment(
        self,
        deployment_id: UUID,
    ) -> None:
        """
        Delete deployment by id.

        Args:
            deployment_id: The deployment id of interest.
        Raises:
            ObjectNotFound: If request returns 404
            RequestError: If requests fails
        """
        pass

    def create_deployment_schedules(
        self,
        deployment_id: UUID,
        schedules: (
            list[tuple["SCHEDULE_TYPES", bool]] | list["DeploymentScheduleCreate"]
        ),
        max_scheduled_runs: int | None = None,
        parameters: dict[str, Any] | None = None,
        slug: str | None = None,
    ) -> list["DeploymentSchedule"]:
        """
        Create deployment schedules.

        Args:
            deployment_id: the deployment ID
            schedules: a list of tuples containing the schedule to create
                       and whether or not it should be active, or a list of
                       DeploymentScheduleCreate objects.
            max_scheduled_runs: The maximum number of scheduled runs for the schedule.
                Only used when schedules is a list of tuples.
            parameters: Parameter overrides for the schedule.
                Only used when schedules is a list of tuples.
            slug: A unique identifier for the schedule.
                Only used when schedules is a list of tuples.

        Raises:
            RequestError: if the schedules were not created for any reason

        Returns:
            the list of schedules created in the backend
        """
        pass

    def read_deployment_schedules(
        self,
        deployment_id: UUID,
    ) -> list["DeploymentSchedule"]:
        """
        Query the Prefect API for a deployment's schedules.

        Args:
            deployment_id: the deployment ID

        Returns:
            a list of DeploymentSchedule model representations of the deployment schedules
        """
        pass

    def update_deployment_schedule(
        self,
        deployment_id: UUID,
        schedule_id: UUID,
        active: bool | None = None,
        schedule: "SCHEDULE_TYPES | None" = None,
        max_scheduled_runs: int | None = None,
        parameters: dict[str, Any] | None = None,
        slug: str | None = None,
    ) -> None:
        """
        Update a deployment schedule by ID.

        Args:
            deployment_id: the deployment ID
            schedule_id: the deployment schedule ID of interest
            active: whether or not the schedule should be active
            schedule: the cron, rrule, or interval schedule this deployment schedule should use
            max_scheduled_runs: The maximum number of scheduled runs for the schedule.
            parameters: Parameter overrides for the schedule.
            slug: A unique identifier for the schedule.
        """
        pass

    def delete_deployment_schedule(
        self,
        deployment_id: UUID,
        schedule_id: UUID,
    ) -> None:
        """
        Delete a deployment schedule.

        Args:
            deployment_id: the deployment ID
            schedule_id: the ID of the deployment schedule to delete.

        Raises:
            RequestError: if the schedules were not deleted for any reason
        """
        pass

    def get_scheduled_flow_runs_for_deployments(
        self,
        deployment_ids: list[UUID],
        scheduled_before: "datetime.datetime | None" = None,
        limit: int | None = None,
    ) -> list["FlowRunResponse"]:
        pass

    def create_flow_run_from_deployment(
        self,
        deployment_id: UUID,
        *,
        parameters: dict[str, Any] | None = None,
        context: dict[str, Any] | None = None,
        state: State[Any] | None = None,
        name: str | None = None,
        tags: Iterable[str] | None = None,
        idempotency_key: str | None = None,
        parent_task_run_id: UUID | None = None,
        work_queue_name: str | None = None,
        job_variables: dict[str, Any] | None = None,
        labels: "KeyValueLabelsField | None" = None,
    ) -> "FlowRun":
        """
        Create a flow run for a deployment.

        Args:
            deployment_id: The deployment ID to create the flow run from
            parameters: Parameter overrides for this flow run. Merged with the
                deployment defaults
            context: Optional run context data
            state: The initial state for the run. If not provided, defaults to
                `Scheduled` for now. Should always be a `Scheduled` type.
            name: An optional name for the flow run. If not provided, the server will
                generate a name.
            tags: An optional iterable of tags to apply to the flow run; these tags
                are merged with the deployment's tags.
            idempotency_key: Optional idempotency key for creation of the flow run.
                If the key matches the key of an existing flow run, the existing run will
                be returned instead of creating a new one.
            parent_task_run_id: if a subflow run is being created, the placeholder task
                run identifier in the parent flow
            work_queue_name: An optional work queue name to add this run to. If not provided,
                will default to the deployment's set work queue.  If one is provided that does not
                exist, a new work queue will be created within the deployment's work pool.
            job_variables: Optional variables that will be supplied to the flow run job.

        Raises:
            RequestError: if the Prefect API does not successfully create a run for any reason

        Returns:
            The flow run model
        """
        pass

    def create_deployment_branch(
        self,
        deployment_id: UUID,
        branch: str,
        options: "DeploymentBranchingOptions | None" = None,
        overrides: "DeploymentUpdate | None" = None,
    ) -> UUID:
        pass


class DeploymentAsyncClient(BaseAsyncClient):
    async def create_deployment(
        self,
        flow_id: UUID,
        name: str,
        version: str | None = None,
        version_info: "VersionInfo | None" = None,
        schedules: list["DeploymentScheduleCreate"] | None = None,
        concurrency_limit: int | None = None,
        concurrency_options: "ConcurrencyOptions | None" = None,
        parameters: dict[str, Any] | None = None,
        description: str | None = None,
        work_queue_name: str | None = None,
        work_pool_name: str | None = None,
        tags: list[str] | None = None,
        storage_document_id: UUID | None = None,
        path: str | None = None,
        entrypoint: str | None = None,
        infrastructure_document_id: UUID | None = None,
        parameter_openapi_schema: dict[str, Any] | None = None,
        paused: bool | None = None,
        pull_steps: list[dict[str, Any]] | None = None,
        enforce_parameter_schema: bool | None = None,
        job_variables: dict[str, Any] | None = None,
        branch: str | None = None,
        base: UUID | None = None,
        root: UUID | None = None,
    ) -> UUID:
        """
        Create a deployment.

        Args:
            flow_id: the flow ID to create a deployment for
            name: the name of the deployment
            version: an optional version string for the deployment
            tags: an optional list of tags to apply to the deployment
            storage_document_id: an reference to the storage block document
                used for the deployed flow
            infrastructure_document_id: an reference to the infrastructure block document
                to use for this deployment
            job_variables: A dictionary of dot delimited infrastructure overrides that
                will be applied at runtime; for example `env.CONFIG_KEY=config_value` or
                `namespace='prefect'`. This argument was previously named `infra_overrides`.
                Both arguments are supported for backwards compatibility.

        Raises:
            RequestError: if the deployment was not created for any reason

        Returns:
            the ID of the deployment in the backend
        """
        pass

    async def _set_deployment_paused_state(
        self, deployment_id: UUID, paused: bool
    ) -> None:
        pass

    @deprecated_callable(
        start_date="Jun 2025",
        help="Use pause_deployment or resume_deployment instead.",
    )
    async def set_deployment_paused_state(
        self, deployment_id: UUID, paused: bool
    ) -> None:
        """
        DEPRECATED: Use pause_deployment or resume_deployment instead.

        Set the paused state of a deployment.

        Args:
            deployment_id: the deployment ID to update
            paused: whether the deployment should be paused
        """
        pass

    async def pause_deployment(self, deployment_id: Union[UUID, str]) -> None:
        """
        Pause a deployment by ID.

        Args:
            deployment_id: The deployment ID of interest (can be a UUID or a string).

        Raises:
            ObjectNotFound: If request returns 404
            RequestError: If request fails
        """
        pass

    async def resume_deployment(self, deployment_id: Union[UUID, str]) -> None:
        """
        Resume (unpause) a deployment by ID.

        Args:
            deployment_id: The deployment ID of interest (can be a UUID or a string).

        Raises:
            ObjectNotFound: If request returns 404
            RequestError: If request fails
        """
        pass

    async def update_deployment(
        self,
        deployment_id: UUID,
        deployment: "DeploymentUpdate",
    ) -> None:
        pass

    async def _create_deployment_from_schema(self, schema: "DeploymentCreate") -> UUID:
        """
        Create a deployment from a prepared `DeploymentCreate` schema.
        """
        pass

    async def read_deployment(
        self,
        deployment_id: Union[UUID, str],
    ) -> "DeploymentResponse":
        """
        Query the Prefect API for a deployment by id.

        Args:
            deployment_id: the deployment ID of interest

        Returns:
            a Deployment model representation of the deployment
        """
        pass

    async def read_deployment_by_name(
        self,
        name: str,
    ) -> "DeploymentResponse":
        """
        Query the Prefect API for a deployment by name.

        Args:
            name: A deployed flow's name: <FLOW_NAME>/<DEPLOYMENT_NAME>

        Raises:
            ObjectNotFound: If request returns 404
            RequestError: If request fails

        Returns:
            a Deployment model representation of the deployment
        """
        pass

    async def read_deployments(
        self,
        *,
        flow_filter: "FlowFilter | None" = None,
        flow_run_filter: "FlowRunFilter | None" = None,
        task_run_filter: "TaskRunFilter | None" = None,
        deployment_filter: "DeploymentFilter | None" = None,
        work_pool_filter: "WorkPoolFilter | None" = None,
        work_queue_filter: "WorkQueueFilter | None" = None,
        limit: int | None = None,
        sort: "DeploymentSort | None" = None,
        offset: int = 0,
    ) -> list["DeploymentResponse"]:
        """
        Query the Prefect API for deployments. Only deployments matching all
        the provided criteria will be returned.

        Args:
            flow_filter: filter criteria for flows
            flow_run_filter: filter criteria for flow runs
            task_run_filter: filter criteria for task runs
            deployment_filter: filter criteria for deployments
            work_pool_filter: filter criteria for work pools
            work_queue_filter: filter criteria for work pool queues
            limit: maximum number of deployments to return. When `None`, the server
                applies `PREFECT_API_DEFAULT_LIMIT` (200 by default).
            offset: an offset for the deployment query.

        Returns:
            a list of Deployment model representations
                of the deployments
        """
        pass

    async def delete_deployment(
        self,
        deployment_id: UUID,
    ) -> None:
        """
        Delete deployment by id.

        Args:
            deployment_id: The deployment id of interest.
        Raises:
            ObjectNotFound: If request returns 404
            RequestError: If requests fails
        """
        pass

    async def create_deployment_schedules(
        self,
        deployment_id: UUID,
        schedules: (
            list[tuple["SCHEDULE_TYPES", bool]] | list["DeploymentScheduleCreate"]
        ),
        max_scheduled_runs: int | None = None,
        parameters: dict[str, Any] | None = None,
        slug: str | None = None,
    ) -> list["DeploymentSchedule"]:
        """
        Create deployment schedules.

        Args:
            deployment_id: the deployment ID
            schedules: a list of tuples containing the schedule to create
                       and whether or not it should be active, or a list of
                       DeploymentScheduleCreate objects.
            max_scheduled_runs: The maximum number of scheduled runs for the schedule.
                Only used when schedules is a list of tuples.
            parameters: Parameter overrides for the schedule.
                Only used when schedules is a list of tuples.
            slug: A unique identifier for the schedule.
                Only used when schedules is a list of tuples.

        Raises:
            RequestError: if the schedules were not created for any reason

        Returns:
            the list of schedules created in the backend
        """
        pass

    async def read_deployment_schedules(
        self,
        deployment_id: UUID,
    ) -> list["DeploymentSchedule"]:
        """
        Query the Prefect API for a deployment's schedules.

        Args:
            deployment_id: the deployment ID

        Returns:
            a list of DeploymentSchedule model representations of the deployment schedules
        """
        pass

    async def update_deployment_schedule(
        self,
        deployment_id: UUID,
        schedule_id: UUID,
        active: bool | None = None,
        schedule: "SCHEDULE_TYPES | None" = None,
        max_scheduled_runs: int | None = None,
        parameters: dict[str, Any] | None = None,
        slug: str | None = None,
    ) -> None:
        """
        Update a deployment schedule by ID.

        Args:
            deployment_id: the deployment ID
            schedule_id: the deployment schedule ID of interest
            active: whether or not the schedule should be active
            schedule: the cron, rrule, or interval schedule this deployment schedule should use
            max_scheduled_runs: The maximum number of scheduled runs for the schedule.
            parameters: Parameter overrides for the schedule.
            slug: A unique identifier for the schedule.
        """
        pass

    async def delete_deployment_schedule(
        self,
        deployment_id: UUID,
        schedule_id: UUID,
    ) -> None:
        """
        Delete a deployment schedule.

        Args:
            deployment_id: the deployment ID
            schedule_id: the ID of the deployment schedule to delete.

        Raises:
            RequestError: if the schedules were not deleted for any reason
        """
        pass

    async def get_scheduled_flow_runs_for_deployments(
        self,
        deployment_ids: list[UUID],
        scheduled_before: "datetime.datetime | None" = None,
        limit: int | None = None,
    ) -> list["FlowRun"]:
        pass

    async def create_flow_run_from_deployment(
        self,
        deployment_id: UUID,
        *,
        parameters: dict[str, Any] | None = None,
        context: dict[str, Any] | None = None,
        state: State[Any] | None = None,
        name: str | None = None,
        tags: Iterable[str] | None = None,
        idempotency_key: str | None = None,
        parent_task_run_id: UUID | None = None,
        work_queue_name: str | None = None,
        job_variables: dict[str, Any] | None = None,
        labels: "KeyValueLabelsField | None" = None,
    ) -> "FlowRun":
        """
        Create a flow run for a deployment.

        Args:
            deployment_id: The deployment ID to create the flow run from
            parameters: Parameter overrides for this flow run. Merged with the
                deployment defaults
            context: Optional run context data
            state: The initial state for the run. If not provided, defaults to
                `Scheduled` for now. Should always be a `Scheduled` type.
            name: An optional name for the flow run. If not provided, the server will
                generate a name.
            tags: An optional iterable of tags to apply to the flow run; these tags
                are merged with the deployment's tags.
            idempotency_key: Optional idempotency key for creation of the flow run.
                If the key matches the key of an existing flow run, the existing run will
                be returned instead of creating a new one.
            parent_task_run_id: if a subflow run is being created, the placeholder task
                run identifier in the parent flow
            work_queue_name: An optional work queue name to add this run to. If not provided,
                will default to the deployment's set work queue.  If one is provided that does not
                exist, a new work queue will be created within the deployment's work pool.
            job_variables: Optional variables that will be supplied to the flow run job.

        Raises:
            RequestError: if the Prefect API does not successfully create a run for any reason

        Returns:
            The flow run model
        """
        pass

    async def create_deployment_branch(
        self,
        deployment_id: UUID,
        branch: str,
        options: "DeploymentBranchingOptions | None" = None,
        overrides: "DeploymentUpdate | None" = None,
    ) -> UUID:
        pass
