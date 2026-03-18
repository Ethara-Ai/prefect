from __future__ import annotations

import base64
from typing import TYPE_CHECKING, Any, Dict, List, Optional
from urllib.parse import quote
from uuid import UUID

import httpx
import pydantic
from httpx import Response
from starlette import status
from typing_extensions import Self

from prefect.client.base import PrefectHttpxAsyncClient
from prefect.exceptions import ObjectNotFound
from prefect.logging import get_logger
from prefect.server.schemas.actions import DeploymentFlowRunCreate, StateCreate
from prefect.server.schemas.core import WorkPool
from prefect.server.schemas.filters import VariableFilter, VariableFilterName
from prefect.server.schemas.responses import DeploymentResponse, OrchestrationResult
from prefect.settings import get_current_settings
from prefect.types import StrictVariableValue

if TYPE_CHECKING:
    import logging

logger: "logging.Logger" = get_logger(__name__)


class BaseClient:
    _http_client: PrefectHttpxAsyncClient

    def __init__(self, additional_headers: dict[str, str] | None = None):
        pass

    async def __aenter__(self) -> Self:
        pass

    async def __aexit__(self, *args: Any) -> None:
        pass


class OrchestrationClient(BaseClient):
    async def read_deployment_raw(self, deployment_id: UUID) -> Response:
        pass

    async def read_deployment(
        self, deployment_id: UUID
    ) -> Optional[DeploymentResponse]:
        pass

    async def read_flow_raw(self, flow_id: UUID) -> Response:
        pass

    async def create_flow_run(
        self, deployment_id: UUID, flow_run_create: DeploymentFlowRunCreate
    ) -> Response:
        pass

    async def read_flow_run_raw(self, flow_run_id: UUID) -> Response:
        pass

    async def read_task_run_raw(self, task_run_id: UUID) -> Response:
        pass

    async def resume_flow_run(self, flow_run_id: UUID) -> OrchestrationResult:
        pass

    async def pause_deployment(self, deployment_id: UUID) -> Response:
        pass

    async def resume_deployment(self, deployment_id: UUID) -> Response:
        pass

    async def set_flow_run_state(
        self, flow_run_id: UUID, state: StateCreate, force: bool = False
    ) -> Response:
        pass

    async def pause_work_pool(self, work_pool_name: str) -> Response:
        pass

    async def resume_work_pool(self, work_pool_name: str) -> Response:
        pass

    async def read_work_pool_raw(self, work_pool_id: UUID) -> Response:
        pass

    async def read_work_pool(self, work_pool_id: UUID) -> Optional[WorkPool]:
        pass

    async def read_work_queue_raw(self, work_queue_id: UUID) -> Response:
        pass

    async def read_work_queue_status_raw(self, work_queue_id: UUID) -> Response:
        pass

    async def pause_work_queue(self, work_queue_id: UUID) -> Response:
        pass

    async def resume_work_queue(self, work_queue_id: UUID) -> Response:
        pass

    async def read_block_document_raw(
        self,
        block_document_id: UUID,
        include_secrets: bool = True,
    ) -> Response:
        pass

    VARIABLE_PAGE_SIZE = 200
    MAX_VARIABLES_PER_WORKSPACE = 1000

    async def read_workspace_variables(
        self, names: Optional[List[str]] = None
    ) -> Dict[str, StrictVariableValue]:
        pass

    async def read_concurrency_limit_v2_raw(
        self, concurrency_limit_id: UUID
    ) -> Response:
        pass


class WorkPoolsOrchestrationClient(BaseClient):
    async def __aenter__(self) -> Self:
        pass

    async def read_work_pool(self, work_pool_name: str) -> WorkPool:
        """
        Reads information for a given work pool
        Args:
            work_pool_name: The name of the work pool to for which to get
                information.
        Returns:
            Information about the requested work pool.
        """
        pass
