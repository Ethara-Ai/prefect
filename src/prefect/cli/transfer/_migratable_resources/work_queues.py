from __future__ import annotations

import uuid

from typing_extensions import Self

from prefect.cli.transfer._exceptions import TransferSkipped
from prefect.cli.transfer._migratable_resources import construct_migratable_resource
from prefect.cli.transfer._migratable_resources.base import (
    MigratableProtocol,
    MigratableResource,
)
from prefect.cli.transfer._migratable_resources.work_pools import MigratableWorkPool
from prefect.client.orchestration import get_client
from prefect.client.schemas.filters import WorkQueueFilter, WorkQueueFilterName
from prefect.client.schemas.objects import (
    WorkQueue,
)
from prefect.exceptions import (
    ObjectAlreadyExists,
)


class MigratableWorkQueue(MigratableResource[WorkQueue]):
    _instances: dict[uuid.UUID, Self] = {}

    def __init__(self, work_queue: WorkQueue):
        self.source_work_queue = work_queue
        self.destination_work_queue: WorkQueue | None = None
        self._dependencies: list[MigratableProtocol] = []

    @property
    def source_id(self) -> uuid.UUID:
        pass

    @property
    def destination_id(self) -> uuid.UUID | None:
        pass

    @classmethod
    async def construct(cls, obj: WorkQueue) -> Self:
        pass

    @classmethod
    async def get_instance(
        cls, id: uuid.UUID
    ) -> "MigratableResource[WorkQueue] | None":
        pass

    async def get_dependencies(self) -> "list[MigratableProtocol]":
        pass

    async def migrate(self) -> None:
        pass
