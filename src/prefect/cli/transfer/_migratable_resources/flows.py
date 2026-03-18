from __future__ import annotations

import uuid

from typing_extensions import Self

from prefect.cli.transfer._exceptions import TransferSkipped
from prefect.cli.transfer._migratable_resources.base import (
    MigratableProtocol,
    MigratableResource,
)
from prefect.client.orchestration import get_client
from prefect.client.schemas.actions import FlowCreate
from prefect.client.schemas.filters import FlowFilter, FlowFilterName
from prefect.client.schemas.objects import Flow
from prefect.exceptions import (
    ObjectAlreadyExists,
)


class MigratableFlow(MigratableResource[Flow]):
    _instances: dict[uuid.UUID, Self] = {}

    def __init__(self, flow: Flow):
        self.source_flow = flow
        self.destination_flow: Flow | None = None

    @property
    def source_id(self) -> uuid.UUID:
        pass

    @property
    def destination_id(self) -> uuid.UUID | None:
        pass

    @classmethod
    async def construct(cls, obj: Flow) -> Self:
        pass

    @classmethod
    async def get_instance(cls, id: uuid.UUID) -> "MigratableResource[Flow] | None":
        pass

    async def get_dependencies(self) -> "list[MigratableProtocol]":
        pass

    async def migrate(self) -> None:
        pass
