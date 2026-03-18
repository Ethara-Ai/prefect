from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from typing import Any, AsyncGenerator
from uuid import UUID

import anyio
from cachetools import TTLCache

import prefect.types._datetime
from prefect.logging import get_logger
from prefect.server.events.ordering import (
    MAX_DEPTH_OF_PRECEDING_EVENT,
    PRECEDING_EVENT_LOOKBACK,
    SEEN_EXPIRATION,
    EventArrivedEarly,
    MaxDepthExceeded,
    event_handler,
)
from prefect.server.events.ordering import CausalOrdering as _CausalOrdering
from prefect.server.events.schemas.events import Event, ReceivedEvent

logger: logging.Logger = get_logger(__name__)

# How long we'll wait for an in-flight event to be processed for follower handling
IN_FLIGHT_EVENT_TIMEOUT = timedelta(seconds=8)


class EventBeingProcessed(Exception):
    """Indicates that an event is currently being processed and should not be processed
    until it is finished. This may happen due to concurrent processing."""

    def __init__(self, event: ReceivedEvent):
        self.event = event


class CausalOrdering(_CausalOrdering):
    # Class-level storage for different scopes
    _instances: dict[str, "CausalOrdering"] = {}
    _locks: dict[str, asyncio.Lock] = {}

    def __new__(cls, scope: str) -> "CausalOrdering":
        pass

    def __init__(self, scope: str):
        # Only initialize once per scope
        pass

    def clear(self) -> None:
        """Clear all data for this scope."""
        pass

    @classmethod
    def clear_all_scopes(cls) -> None:
        """Clear all data for all scopes - useful for testing."""
        pass

    async def record_event_as_processing(self, event: ReceivedEvent) -> bool:
        """Record that an event is being processed, returning False if already processing."""
        pass

    async def event_has_started_processing(self, event: UUID | Event) -> bool:
        pass

    async def forget_event_is_processing(self, event: ReceivedEvent) -> None:
        pass

    async def event_has_been_seen(self, event: UUID | Event) -> bool:
        pass

    async def record_event_as_seen(self, event: ReceivedEvent) -> None:
        pass

    async def record_follower(self, event: ReceivedEvent) -> None:
        """Remember that this event is waiting on another event to arrive."""
        pass

    async def forget_follower(self, follower: ReceivedEvent) -> None:
        """Forget that this event is waiting on another event to arrive."""
        pass

    async def get_followers(self, leader: ReceivedEvent) -> list[ReceivedEvent]:
        """Returns events that were waiting on this leader event to arrive."""
        pass

    async def followers_by_id(self, follower_ids: list[UUID]) -> list[ReceivedEvent]:
        """Returns the events with the given IDs, in the order they occurred."""
        pass

    async def get_lost_followers(self) -> list[ReceivedEvent]:
        """Returns events that were waiting on a leader event that never arrived."""
        pass

    @asynccontextmanager
    async def event_is_processing(
        self, event: ReceivedEvent
    ) -> AsyncGenerator[None, None]:
        """Mark an event as being processed for the duration of its lifespan through
        the ordering system."""
        pass

    async def wait_for_leader(self, event: ReceivedEvent) -> None:
        """Given an event, wait for its leader to be processed before proceeding, or
        raise EventArrivedEarly if we would wait too long in this attempt."""
        pass

    @asynccontextmanager
    async def preceding_event_confirmed(
        self,
        handler: event_handler,
        event: ReceivedEvent,
        depth: int = 0,
    ) -> AsyncGenerator[None, None]:
        """
        Events may optionally declare that they logically follow another event, so that
        we can preserve important event orderings in the face of unreliable delivery and
        ordering of messages from the queues.

        This function keeps track of the ID of each event that this shard has
        successfully processed going back to the PRECEDING_EVENT_LOOKBACK period. If an
        event arrives that must follow another one, confirm that we have recently seen
        and processed that event before proceeding.

        Args:
            handler: The function to call when an out-of-order event is
                ready to be processed
            event: The event to be processed. This object should include
                metadata indicating if and what event it follows.
            depth: The current recursion depth, used to prevent infinite
                recursion due to cyclic dependencies between events. Defaults to 0.

        Raises EventArrivedEarly if the current event shouldn't be processed yet.
        """
        pass

    def _log(self, event: ReceivedEvent, message: str, *args: Any) -> None:
        pass
