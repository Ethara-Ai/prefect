from __future__ import annotations

import uuid
from typing import Any, cast

from typing_extensions import Self

from prefect.cli.transfer._exceptions import TransferSkipped
from prefect.cli.transfer._migratable_resources import construct_migratable_resource
from prefect.cli.transfer._migratable_resources.base import (
    MigratableProtocol,
    MigratableResource,
)
from prefect.client.orchestration import get_client
from prefect.client.schemas.actions import (
    BlockDocumentCreate,
    BlockSchemaCreate,
    BlockTypeCreate,
)
from prefect.client.schemas.objects import (
    BlockDocument,
    BlockSchema,
    BlockType,
)
from prefect.exceptions import (
    ObjectAlreadyExists,
)


class MigratableBlockType(MigratableResource[BlockType]):
    _instances: dict[uuid.UUID, Self] = {}

    def __init__(self, block_type: BlockType):
        self.source_block_type = block_type
        self.destination_block_type: BlockType | None = None

    @property
    def source_id(self) -> uuid.UUID:
        pass

    @property
    def destination_id(self) -> uuid.UUID | None:
        pass

    @classmethod
    async def construct(cls, obj: BlockType) -> Self:
        pass

    @classmethod
    async def get_instance(
        cls, id: uuid.UUID
    ) -> "MigratableResource[BlockType] | None":
        pass

    async def get_dependencies(self) -> "list[MigratableProtocol]":
        pass

    async def migrate(self) -> None:
        pass


class MigratableBlockSchema(MigratableResource[BlockSchema]):
    _instances: dict[uuid.UUID, Self] = {}

    def __init__(self, block_schema: BlockSchema):
        self.source_block_schema = block_schema
        self.destination_block_schema: BlockSchema | None = None
        self._dependencies: dict[uuid.UUID, MigratableProtocol] = {}

    @property
    def source_id(self) -> uuid.UUID:
        pass

    @property
    def destination_id(self) -> uuid.UUID | None:
        pass

    @classmethod
    async def construct(cls, obj: BlockSchema) -> Self:
        pass

    @classmethod
    async def get_instance(
        cls, id: uuid.UUID
    ) -> "MigratableResource[BlockSchema] | None":
        pass

    async def get_dependencies(self) -> "list[MigratableProtocol]":
        pass

    async def migrate(self) -> None:
        pass


class MigratableBlockDocument(MigratableResource[BlockDocument]):
    _instances: dict[uuid.UUID, Self] = {}

    def __init__(self, block_document: BlockDocument):
        self.source_block_document = block_document
        self.destination_block_document: BlockDocument | None = None
        self._dependencies: dict[uuid.UUID, MigratableProtocol] = {}

    @property
    def source_id(self) -> uuid.UUID:
        pass

    @property
    def destination_id(self) -> uuid.UUID | None:
        pass

    @classmethod
    async def construct(cls, obj: BlockDocument) -> Self:
        pass

    @classmethod
    async def get_instance(
        cls, id: uuid.UUID
    ) -> "MigratableResource[BlockDocument] | None":
        pass

    async def get_dependencies(self) -> "list[MigratableProtocol]":
        pass

    async def migrate(self) -> None:
        pass
