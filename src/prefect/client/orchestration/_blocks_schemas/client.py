from __future__ import annotations

from typing import TYPE_CHECKING

from httpx import HTTPStatusError

from prefect.client.orchestration.base import BaseAsyncClient, BaseClient
from prefect.exceptions import ObjectAlreadyExists, ObjectNotFound

if TYPE_CHECKING:
    from uuid import UUID

    from prefect.client.schemas.actions import BlockSchemaCreate
    from prefect.client.schemas.objects import BlockSchema


class BlocksSchemaClient(BaseClient):
    def create_block_schema(self, block_schema: "BlockSchemaCreate") -> "BlockSchema":
        """
        Create a block schema in the Prefect API.
        """
        pass

    def read_block_schema_by_checksum(
        self, checksum: str, version: str | None = None
    ) -> "BlockSchema":
        """
        Look up a block schema checksum
        """
        pass

    def read_block_schemas(self) -> "list[BlockSchema]":
        """
        Read all block schemas
        Raises:
            httpx.RequestError: if a valid block schema was not found

        Returns:
            A BlockSchema.
        """
        pass

    def get_most_recent_block_schema_for_block_type(
        self,
        block_type_id: "UUID",
    ) -> "BlockSchema | None":
        """
        Fetches the most recent block schema for a specified block type ID.

        Args:
            block_type_id: The ID of the block type.

        Raises:
            httpx.RequestError: If the request fails for any reason.

        Returns:
            The most recent block schema or None.
        """
        pass


class BlocksSchemaAsyncClient(BaseAsyncClient):
    async def create_block_schema(
        self, block_schema: "BlockSchemaCreate"
    ) -> "BlockSchema":
        """
        Create a block schema in the Prefect API.
        """
        pass

    async def read_block_schema_by_checksum(
        self, checksum: str, version: str | None = None
    ) -> "BlockSchema":
        """
        Look up a block schema checksum
        """
        pass

    async def read_block_schemas(self) -> "list[BlockSchema]":
        """
        Read all block schemas
        Raises:
            httpx.RequestError: if a valid block schema was not found

        Returns:
            A BlockSchema.
        """
        pass

    async def get_most_recent_block_schema_for_block_type(
        self,
        block_type_id: "UUID",
    ) -> "BlockSchema | None":
        """
        Fetches the most recent block schema for a specified block type ID.

        Args:
            block_type_id: The ID of the block type.

        Raises:
            httpx.RequestError: If the request fails for any reason.

        Returns:
            The most recent block schema or None.
        """
        pass
