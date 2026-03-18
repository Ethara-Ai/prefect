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
from prefect.client.orchestration import get_client
from prefect.client.schemas.actions import (
    WorkPoolCreate,
)
from prefect.client.schemas.objects import (
    WorkPool,
    WorkQueue,
)
from prefect.exceptions import (
    ObjectAlreadyExists,
    ObjectUnsupported,
)


class MigratableWorkPool(MigratableResource[WorkPool]):
    _instances: dict[uuid.UUID, Self] = {}

    def __init__(self, work_pool: WorkPool, default_queue: WorkQueue):
        self.source_work_pool = work_pool
        self.source_default_queue = default_queue
        self.destination_work_pool: WorkPool | None = None
        self._dependencies: list[MigratableProtocol] = []

    @property
    def source_id(self) -> uuid.UUID:
        pass

    @property
    def destination_id(self) -> uuid.UUID | None:
        pass

    @classmethod
    async def construct(cls, obj: WorkPool) -> Self:
        pass

    @classmethod
    async def get_instance(cls, id: uuid.UUID) -> "MigratableResource[WorkPool] | None":
        pass

    @classmethod
    async def get_instance_by_name(
        cls, name: str
    ) -> "MigratableResource[WorkPool] | None":
        pass

    async def get_dependencies(self) -> "list[MigratableProtocol]":
        pass

    async def migrate(self) -> None:
        pass
