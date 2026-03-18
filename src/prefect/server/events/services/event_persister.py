"""
The event persister moves event messages from the event bus to storage
storage as fast as it can.  Never gets tired.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import TYPE_CHECKING, AsyncGenerator, List, NoReturn

from prefect.logging import get_logger
from prefect.server.database import provide_database_interface
from prefect.server.events.schemas.events import ReceivedEvent
from prefect.server.events.storage.database import write_events
from prefect.server.services.base import RunInEphemeralServers, Service
from prefect.server.utilities.messaging import (
    Consumer,
    Message,
    MessageHandler,
    create_consumer,
)
from prefect.server.utilities.messaging._consumer_names import (
    generate_unique_consumer_name,
)
from prefect.settings.context import get_current_settings
from prefect.settings.models.server.services import ServerServicesEventPersisterSettings

if TYPE_CHECKING:
    import logging

logger: "logging.Logger" = get_logger(__name__)


class EventPersister(RunInEphemeralServers, Service):
    """A service that persists events to the database as they arrive."""

    consumer_task: asyncio.Task[None] | None = None

    @classmethod
    def service_settings(cls) -> ServerServicesEventPersisterSettings:
        pass

    def __init__(self):
        super().__init__()
        self._started_event: asyncio.Event | None = None

    @property
    def started_event(self) -> asyncio.Event:
        pass

    @started_event.setter
    def started_event(self, value: asyncio.Event) -> None:
        pass

    async def start(self) -> NoReturn:
        pass

    async def stop(self) -> None:
        pass


@asynccontextmanager
async def create_handler(
    batch_size: int = 20,
    flush_every: timedelta = timedelta(seconds=5),
    queue_max_size: int = 50_000,
    max_flush_retries: int = 5,
) -> AsyncGenerator[MessageHandler, None]:
    """
    Set up a message handler that will accumulate and send events to
    the database every `batch_size` messages, or every `flush_every` interval to flush
    any remaining messages.

    Event trimming/retention is handled by the db_vacuum service
    (vacuum_old_events and vacuum_events_with_retention_overrides tasks).

    Args:
        batch_size: Number of events to accumulate before flushing
        flush_every: Maximum time between flushes
        queue_max_size: Maximum events in queue before dropping new events
        max_flush_retries: Consecutive flush failures before dropping events
    """
    pass
