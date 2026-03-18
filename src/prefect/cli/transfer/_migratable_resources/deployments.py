from __future__ import annotations

import uuid

from typing_extensions import Self

from prefect.cli.transfer._exceptions import TransferSkipped
from prefect.cli.transfer._migratable_resources import construct_migratable_resource
from prefect.cli.transfer._migratable_resources.base import (
    MigratableProtocol,
    MigratableResource,
)
from prefect.cli.transfer._migratable_resources.blocks import MigratableBlockDocument
from prefect.cli.transfer._migratable_resources.flows import MigratableFlow
from prefect.cli.transfer._migratable_resources.work_pools import MigratableWorkPool
from prefect.cli.transfer._migratable_resources.work_queues import MigratableWorkQueue
from prefect.client.orchestration import get_client
from prefect.client.schemas.actions import DeploymentScheduleCreate
from prefect.client.schemas.responses import DeploymentResponse
from prefect.exceptions import (
    ObjectAlreadyExists,
    ObjectLimitReached,
)


class MigratableDeployment(MigratableResource[DeploymentResponse]):
    _instances: dict[uuid.UUID, Self] = {}

    def __init__(self, deployment: DeploymentResponse):
        self.source_deployment = deployment
        self.destination_deployment: DeploymentResponse | None = None
        self._dependencies: dict[uuid.UUID, MigratableProtocol] = {}

    @property
    def source_id(self) -> uuid.UUID:
        pass

    @property
    def destination_id(self) -> uuid.UUID | None:
        pass

    @classmethod
    async def construct(cls, obj: DeploymentResponse) -> Self:
        pass

    @classmethod
    async def get_instance(
        cls, id: uuid.UUID
    ) -> "MigratableResource[DeploymentResponse] | None":
        pass

    async def get_dependencies(self) -> "list[MigratableProtocol]":
        pass

    async def migrate(self) -> None:
        pass
