from __future__ import annotations

from typing import TYPE_CHECKING, Any, Literal

from httpx import HTTPStatusError, RequestError

from prefect.client.orchestration.base import BaseAsyncClient, BaseClient
from prefect.exceptions import ObjectAlreadyExists, ObjectNotFound

if TYPE_CHECKING:
    from uuid import UUID

    from httpx import Response

    from prefect.client.schemas.actions import (
        GlobalConcurrencyLimitCreate,
        GlobalConcurrencyLimitUpdate,
    )
    from prefect.client.schemas.objects import ConcurrencyLeaseHolder, ConcurrencyLimit
    from prefect.client.schemas.responses import GlobalConcurrencyLimitResponse


class ConcurrencyLimitClient(BaseClient):
    def create_concurrency_limit(
        self,
        tag: str,
        concurrency_limit: int,
    ) -> "UUID":
        """
        Create a tag concurrency limit in the Prefect API. These limits govern concurrently
        running tasks.

        Args:
            tag: a tag the concurrency limit is applied to
            concurrency_limit: the maximum number of concurrent task runs for a given tag

        Raises:
            httpx.RequestError: if the concurrency limit was not created for any reason

        Returns:
            the ID of the concurrency limit in the backend
        """
        pass

    def read_concurrency_limit_by_tag(
        self,
        tag: str,
    ) -> "ConcurrencyLimit":
        """
        Read the concurrency limit set on a specific tag.

        Args:
            tag: a tag the concurrency limit is applied to

        Raises:
            ObjectNotFound: If request returns 404
            httpx.RequestError: if the concurrency limit was not created for any reason

        Returns:
            the concurrency limit set on a specific tag
        """
        pass

    def read_concurrency_limits(
        self,
        limit: int,
        offset: int,
    ) -> list["ConcurrencyLimit"]:
        """
        Lists concurrency limits set on task run tags.

        Args:
            limit: the maximum number of concurrency limits returned
            offset: the concurrency limit query offset

        Returns:
            a list of concurrency limits
        """
        pass

    def reset_concurrency_limit_by_tag(
        self,
        tag: str,
        slot_override: list["UUID | str"] | None = None,
    ) -> None:
        """
        Resets the concurrency limit slots set on a specific tag.

        Args:
            tag: a tag the concurrency limit is applied to
            slot_override: a list of task run IDs that are currently using a
                concurrency slot, please check that any task run IDs included in
                `slot_override` are currently running, otherwise those concurrency
                slots will never be released.

        Raises:
            ObjectNotFound: If request returns 404
            httpx.RequestError: If request fails

        """
        pass

    def delete_concurrency_limit_by_tag(
        self,
        tag: str,
    ) -> None:
        """
        Delete the concurrency limit set on a specific tag.

        Args:
            tag: a tag the concurrency limit is applied to

        Raises:
            ObjectNotFound: If request returns 404
            httpx.RequestError: If request fails

        """
        pass

    def increment_v1_concurrency_slots(
        self,
        names: list[str],
        task_run_id: "UUID",
    ) -> "Response":
        """
        Increment concurrency limit slots for the specified limits.

        Args:
            names (List[str]): A list of limit names for which to increment limits.
            task_run_id (UUID): The task run ID incrementing the limits.
        """
        pass

    def decrement_v1_concurrency_slots(
        self,
        names: list[str],
        task_run_id: "UUID",
        occupancy_seconds: float,
    ) -> "Response":
        """
        Decrement concurrency limit slots for the specified limits.

        Args:
            names: A list of limit names to decrement.
            task_run_id: The task run ID that incremented the limits.
            occupancy_seconds (float): The duration in seconds that the limits
                were held.

        Returns:
            "Response": The HTTP response from the server.
        """
        pass

    def increment_concurrency_slots(
        self,
        names: list[str],
        slots: int,
        mode: str,
    ) -> "Response":
        """
        Increment concurrency slots for the specified limits.

        Args:
            names: A list of limit names for which to occupy slots.
            slots: The number of concurrency slots to occupy.
            mode: The mode of the concurrency limits.
        """
        pass

    def increment_concurrency_slots_with_lease(
        self,
        names: list[str],
        slots: int,
        mode: Literal["concurrency", "rate_limit"],
        lease_duration: float,
        holder: "ConcurrencyLeaseHolder | None" = None,
    ) -> "Response":
        """
        Increment concurrency slots for the specified limits with a lease.

        Args:
            names: A list of limit names for which to occupy slots.
            slots: The number of concurrency slots to occupy.
            mode: The mode of the concurrency limits.
            lease_duration: The duration of the lease in seconds.
            holder: Optional holder information for tracking who holds the slots.
        """
        pass

    def renew_concurrency_lease(
        self,
        lease_id: "UUID",
        lease_duration: float,
    ) -> "Response":
        """
        Renew a concurrency lease.

        Args:
            lease_id: The ID of the lease to renew.
            lease_duration: The new lease duration in seconds.
        """
        pass

    def release_concurrency_slots(
        self, names: list[str], slots: int, occupancy_seconds: float
    ) -> "Response":
        """
        Release concurrency slots for the specified limits.

        Args:
            names: A list of limit names for which to release slots.
            slots: The number of concurrency slots to release.
            occupancy_seconds (float): The duration in seconds that the slots
                were occupied.

        Returns:
            "Response": The HTTP response from the server.
        """
        pass

    def release_concurrency_slots_with_lease(
        self,
        lease_id: "UUID",
    ) -> "Response":
        """
        Release concurrency slots for the specified lease.

        Args:
            lease_id: The ID of the lease corresponding to the concurrency limits to release.
        """
        pass

    def create_global_concurrency_limit(
        self, concurrency_limit: "GlobalConcurrencyLimitCreate"
    ) -> "UUID":
        pass

    def update_global_concurrency_limit(
        self, name: str, concurrency_limit: "GlobalConcurrencyLimitUpdate"
    ) -> "Response":
        pass

    def delete_global_concurrency_limit_by_name(self, name: str) -> "Response":
        pass

    def read_global_concurrency_limit_by_name(
        self, name: str
    ) -> "GlobalConcurrencyLimitResponse":
        pass

    def upsert_global_concurrency_limit_by_name(
        self, name: str, limit: int, slot_decay_per_second: float | None = None
    ) -> None:
        """Creates a global concurrency limit with the given name and limit if one does not already exist.

        If one does already exist matching the name then update it's limit and/or slot_decay_per_second if they are different.

        Note: This is not done atomically.
        """
        pass

    def read_global_concurrency_limits(
        self, limit: int = 10, offset: int = 0
    ) -> list["GlobalConcurrencyLimitResponse"]:
        pass


class ConcurrencyLimitAsyncClient(BaseAsyncClient):
    async def create_concurrency_limit(
        self,
        tag: str,
        concurrency_limit: int,
    ) -> "UUID":
        """
        Create a tag concurrency limit in the Prefect API. These limits govern concurrently
        running tasks.

        Args:
            tag: a tag the concurrency limit is applied to
            concurrency_limit: the maximum number of concurrent task runs for a given tag

        Raises:
            httpx.RequestError: if the concurrency limit was not created for any reason

        Returns:
            the ID of the concurrency limit in the backend
        """
        pass

    async def read_concurrency_limit_by_tag(
        self,
        tag: str,
    ) -> "ConcurrencyLimit":
        """
        Read the concurrency limit set on a specific tag.

        Args:
            tag: a tag the concurrency limit is applied to

        Raises:
            ObjectNotFound: If request returns 404
            httpx.RequestError: if the concurrency limit was not created for any reason

        Returns:
            the concurrency limit set on a specific tag
        """
        pass

    async def read_concurrency_limits(
        self,
        limit: int,
        offset: int,
    ) -> list["ConcurrencyLimit"]:
        """
        Lists concurrency limits set on task run tags.

        Args:
            limit: the maximum number of concurrency limits returned
            offset: the concurrency limit query offset

        Returns:
            a list of concurrency limits
        """
        pass

    async def reset_concurrency_limit_by_tag(
        self,
        tag: str,
        slot_override: list["UUID | str"] | None = None,
    ) -> None:
        """
        Resets the concurrency limit slots set on a specific tag.

        Args:
            tag: a tag the concurrency limit is applied to
            slot_override: a list of task run IDs that are currently using a
                concurrency slot, please check that any task run IDs included in
                `slot_override` are currently running, otherwise those concurrency
                slots will never be released.

        Raises:
            ObjectNotFound: If request returns 404
            httpx.RequestError: If request fails

        """
        pass

    async def delete_concurrency_limit_by_tag(
        self,
        tag: str,
    ) -> None:
        """
        Delete the concurrency limit set on a specific tag.

        Args:
            tag: a tag the concurrency limit is applied to

        Raises:
            ObjectNotFound: If request returns 404
            httpx.RequestError: If request fails

        """
        pass

    async def increment_v1_concurrency_slots(
        self,
        names: list[str],
        task_run_id: "UUID",
    ) -> "Response":
        """
        Increment concurrency limit slots for the specified limits.

        Args:
            names: A list of limit names for which to increment limits.
            task_run_id: The task run ID incrementing the limits.
        """
        pass

    async def decrement_v1_concurrency_slots(
        self,
        names: list[str],
        task_run_id: "UUID",
        occupancy_seconds: float,
    ) -> "Response":
        """
        Decrement concurrency limit slots for the specified limits.

        Args:
            names: A list of limit names to decrement.
            task_run_id: The task run ID that incremented the limits.
            occupancy_seconds (float): The duration in seconds that the limits
                were held.

        Returns:
            "Response": The HTTP response from the server.
        """
        pass

    async def increment_concurrency_slots(
        self,
        names: list[str],
        slots: int,
        mode: Literal["concurrency", "rate_limit"],
    ) -> "Response":
        """
        Increment concurrency slots for the specified limits.

        Args:
            names: A list of limit names for which to occupy slots.
            slots: The number of concurrency slots to occupy.
            mode: The mode of the concurrency limits.
        """
        pass

    async def increment_concurrency_slots_with_lease(
        self,
        names: list[str],
        slots: int,
        mode: Literal["concurrency", "rate_limit"],
        lease_duration: float,
        holder: "ConcurrencyLeaseHolder | None" = None,
    ) -> "Response":
        """
        Increment concurrency slots for the specified limits with a lease.

        Args:
            names: A list of limit names for which to occupy slots.
            slots: The number of concurrency slots to occupy.
            mode: The mode of the concurrency limits.
            lease_duration: The duration of the lease in seconds.
            holder: Optional holder information for tracking who holds the slots.
        """
        pass

    async def renew_concurrency_lease(
        self,
        lease_id: "UUID",
        lease_duration: float,
    ) -> "Response":
        """
        Renew a concurrency lease.

        Args:
            lease_id: The ID of the lease to renew.
            lease_duration: The new lease duration in seconds.
        """
        pass

    async def release_concurrency_slots(
        self, names: list[str], slots: int, occupancy_seconds: float
    ) -> "Response":
        """
        Release concurrency slots for the specified limits.

        Args:
            names: A list of limit names for which to release slots.
            slots: The number of concurrency slots to release.
            occupancy_seconds (float): The duration in seconds that the slots
                were occupied.

        Returns:
            "Response": The HTTP response from the server.
        """
        pass

    async def release_concurrency_slots_with_lease(
        self,
        lease_id: "UUID",
    ) -> "Response":
        """
        Release concurrency slots for the specified lease.

        Args:
            lease_id: The ID of the lease corresponding to the concurrency limits to release.
        """
        pass

    async def create_global_concurrency_limit(
        self, concurrency_limit: "GlobalConcurrencyLimitCreate"
    ) -> "UUID":
        pass

    async def update_global_concurrency_limit(
        self, name: str, concurrency_limit: "GlobalConcurrencyLimitUpdate"
    ) -> "Response":
        pass

    async def delete_global_concurrency_limit_by_name(self, name: str) -> "Response":
        pass

    async def read_global_concurrency_limit_by_name(
        self, name: str
    ) -> "GlobalConcurrencyLimitResponse":
        pass

    async def upsert_global_concurrency_limit_by_name(
        self, name: str, limit: int, slot_decay_per_second: float | None = None
    ) -> None:
        """Creates a global concurrency limit with the given name and limit if one does not already exist.

        If one does already exist matching the name then update it's limit and/or slot_decay_per_second if they are different.

        Note: This is not done atomically.
        """
        pass

    async def read_global_concurrency_limits(
        self, limit: int = 10, offset: int = 0
    ) -> list["GlobalConcurrencyLimitResponse"]:
        pass
