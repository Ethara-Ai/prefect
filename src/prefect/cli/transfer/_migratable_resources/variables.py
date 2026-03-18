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
    VariableCreate,
)
from prefect.client.schemas.objects import (
    Variable,
)
from prefect.exceptions import (
    ObjectAlreadyExists,
)


class MigratableVariable(MigratableResource[Variable]):
    _instances: dict[uuid.UUID, Self] = {}

    def __init__(self, variable: Variable):
        self.source_variable = variable
        self.destination_variable: Variable | None = None

    @property
    def source_id(self) -> uuid.UUID:
        pass

    @property
    def destination_id(self) -> uuid.UUID | None:
        pass

    @classmethod
    async def construct(cls, obj: Variable) -> Self:
        pass

    @classmethod
    async def get_instance(cls, id: uuid.UUID) -> "MigratableResource[Variable] | None":
        pass

    async def get_dependencies(self) -> "list[MigratableProtocol]":
        pass

    async def migrate(self) -> None:
        pass
