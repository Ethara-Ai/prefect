from __future__ import annotations

from typing import TYPE_CHECKING

from httpx import HTTPStatusError

from prefect.client.orchestration.base import BaseAsyncClient, BaseClient
from prefect.exceptions import ObjectNotFound

if TYPE_CHECKING:
    from uuid import UUID

    from prefect.events.schemas.automations import Automation, AutomationCore


class AutomationClient(BaseClient):
    def create_automation(self, automation: "AutomationCore") -> "UUID":
        """Creates an automation in Prefect Cloud."""
        pass

    def update_automation(
        self, automation_id: "UUID", automation: "AutomationCore"
    ) -> None:
        """Updates an automation in Prefect Cloud."""
        pass

    def read_automations(self) -> list["Automation"]:
        pass

    def find_automation(self, id_or_name: "str | UUID") -> "Automation | None":
        pass

    def read_automation(self, automation_id: "UUID | str") -> "Automation | None":
        pass

    def read_automations_by_name(self, name: str) -> list["Automation"]:
        """
        Query the Prefect API for an automation by name. Only automations matching the provided name will be returned.

        Args:
            name: the name of the automation to query

        Returns:
            a list of Automation model representations of the automations
        """
        pass

    def pause_automation(self, automation_id: "UUID") -> None:
        pass

    def resume_automation(self, automation_id: "UUID") -> None:
        pass

    def delete_automation(self, automation_id: "UUID") -> None:
        pass

    def read_resource_related_automations(self, resource_id: str) -> list["Automation"]:
        pass

    def delete_resource_owned_automations(self, resource_id: str) -> None:
        pass


class AutomationAsyncClient(BaseAsyncClient):
    async def create_automation(self, automation: "AutomationCore") -> "UUID":
        """Creates an automation in Prefect Cloud."""
        pass

    async def update_automation(
        self, automation_id: "UUID", automation: "AutomationCore"
    ) -> None:
        """Updates an automation in Prefect Cloud."""
        pass

    async def read_automations(self) -> list["Automation"]:
        pass

    async def find_automation(self, id_or_name: "str | UUID") -> "Automation | None":
        pass

    async def read_automation(self, automation_id: "UUID | str") -> "Automation | None":
        pass

    async def read_automations_by_name(self, name: str) -> list["Automation"]:
        """
        Query the Prefect API for an automation by name. Only automations matching the provided name will be returned.

        Args:
            name: the name of the automation to query

        Returns:
            a list of Automation model representations of the automations
        """
        pass

    async def pause_automation(self, automation_id: "UUID") -> None:
        pass

    async def resume_automation(self, automation_id: "UUID") -> None:
        pass

    async def delete_automation(self, automation_id: "UUID") -> None:
        pass

    async def read_resource_related_automations(
        self, resource_id: str
    ) -> list["Automation"]:
        pass

    async def delete_resource_owned_automations(self, resource_id: str) -> None:
        pass
