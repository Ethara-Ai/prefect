from collections import defaultdict
from contextlib import asynccontextmanager
from typing import (
    TYPE_CHECKING,
    List,
    Mapping,
    MutableMapping,
    Union,
)
from uuid import UUID

import sqlalchemy as sa
from cachetools import TTLCache

import prefect.types._datetime
from prefect.logging import get_logger
from prefect.server.database import PrefectDBInterface, db_injector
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

if TYPE_CHECKING:
    import logging

logger: "logging.Logger" = get_logger(__name__)


class CausalOrdering(_CausalOrdering):
    _seen_events: Mapping[str, MutableMapping[UUID, bool]] = defaultdict(
        lambda: TTLCache(maxsize=10000, ttl=SEEN_EXPIRATION.total_seconds())
    )

    scope: str

    def __init__(self, scope: str):
        self.scope = scope

    async def event_has_been_seen(self, event: Union[UUID, Event]) -> bool:
        pass

    async def record_event_as_seen(self, event: ReceivedEvent) -> None:
        pass

    @db_injector
    async def record_follower(
        self, db: PrefectDBInterface, event: ReceivedEvent
    ) -> None:
        """Remember that this event is waiting on another event to arrive"""
        pass

    @db_injector
    async def forget_follower(
        self, db: PrefectDBInterface, follower: ReceivedEvent
    ) -> None:
        """Forget that this event is waiting on another event to arrive"""
        pass

    @db_injector
    async def get_followers(
        self, db: PrefectDBInterface, leader: ReceivedEvent
    ) -> List[ReceivedEvent]:
        """Returns events that were waiting on this leader event to arrive"""
        pass

    @db_injector
    async def get_lost_followers(self, db: PrefectDBInterface) -> List[ReceivedEvent]:
        """Returns events that were waiting on a leader event that never arrived"""
        pass

    @asynccontextmanager
    async def preceding_event_confirmed(
        self, handler: event_handler, event: ReceivedEvent, depth: int = 0
    ):
        """Events may optionally declare that they logically follow another event, so that
        we can preserve important event orderings in the face of unreliable delivery and
        ordering of messages from the queues.

        This function keeps track of the ID of each event that this shard has successfully
        processed going back to the PRECEDING_EVENT_LOOKBACK period.  If an event arrives
        that must follow another one, confirm that we have recently seen and processed that
        event before proceeding.

        Args:
        event (ReceivedEvent): The event to be processed. This object should include metadata indicating
            if and what event it follows.
        depth (int, optional): The current recursion depth, used to prevent infinite recursion due to
            cyclic dependencies between events. Defaults to 0.


        Raises EventArrivedEarly if the current event shouldn't be processed yet."""
        pass
