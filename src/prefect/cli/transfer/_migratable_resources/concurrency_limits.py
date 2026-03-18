from __future__ import annotations

import uuid

from typing_extensions import Self

from prefect.cli.transfer._exceptions import TransferSkipped
from prefect.cli.transfer._migratable_resources.base import (
    MigratableProtocol,
    MigratableResource,
)
from prefect.client.orchestration import get_client
from prefect.client.schemas.actions import (
    GlobalConcurrencyLimitCreate,
)
from prefect.client.schemas.responses import (
    GlobalConcurrencyLimitResponse,
)
from prefect.exceptions import (
    ObjectAlreadyExists,
)


class MigratableGlobalConcurrencyLimit(
    MigratableResource[GlobalConcurrencyLimitResponse]
):
    _instances: dict[uuid.UUID, Self] = {}

    def __init__(self, global_concurrency_limit: GlobalConcurrencyLimitResponse):
        self.source_global_concurrency_limit = global_concurrency_limit
        self.destination_global_concurrency_limit: (
            GlobalConcurrencyLimitResponse | None
        ) = None

    @property
    def source_id(self) -> uuid.UUID:
        pass

    @property
    def destination_id(self) -> uuid.UUID | None:
        pass

    @classmethod
    async def construct(cls, obj: GlobalConcurrencyLimitResponse) -> Self:
        pass

    @classmethod
    async def get_instance(
        cls, id: uuid.UUID
    ) -> "MigratableResource[GlobalConcurrencyLimitResponse] | None":
        pass

    async def get_dependencies(self) -> "list[MigratableProtocol]":
        pass

    async def migrate(self) -> None:
        pass
