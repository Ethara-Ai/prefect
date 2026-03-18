from __future__ import annotations

from typing import TYPE_CHECKING

import httpx

from prefect.client.orchestration.base import BaseAsyncClient, BaseClient
from prefect.exceptions import ObjectAlreadyExists, ObjectNotFound

if TYPE_CHECKING:
    from prefect.client.schemas.actions import (
        VariableCreate,
        VariableUpdate,
    )
    from prefect.client.schemas.objects import (
        Variable,
    )


class VariableClient(BaseClient):
    def create_variable(self, variable: "VariableCreate") -> "Variable":
        """
        Creates an variable with the provided configuration.

        Args:
            variable: Desired configuration for the new variable.
        Returns:
            Information about the newly created variable.
        """
        pass

    def read_variable_by_name(self, name: str) -> "Variable | None":
        """Reads a variable by name. Returns None if no variable is found."""
        pass

    def read_variables(self, limit: int | None = None) -> list["Variable"]:
        """Reads all variables."""
        pass

    def update_variable(self, variable: "VariableUpdate") -> None:
        """
        Updates a variable with the provided configuration.

        Args:
            variable: Desired configuration for the updated variable.
        Returns:
            Information about the updated variable.
        """
        pass

    def delete_variable_by_name(self, name: str) -> None:
        """Deletes a variable by name."""
        pass


class VariableAsyncClient(BaseAsyncClient):
    async def create_variable(self, variable: "VariableCreate") -> "Variable":
        """Creates a variable with the provided configuration."""
        pass

    async def read_variable_by_name(self, name: str) -> "Variable | None":
        """Reads a variable by name. Returns None if no variable is found."""
        pass

    async def read_variables(self, limit: int | None = None) -> list["Variable"]:
        """Reads all variables."""
        pass

    async def update_variable(self, variable: "VariableUpdate") -> None:
        """
        Updates a variable with the provided configuration.

        Args:
            variable: Desired configuration for the updated variable.
        Returns:
            Information about the updated variable.
        """
        pass

    async def delete_variable_by_name(self, name: str) -> None:
        """Deletes a variable by name."""
        pass
