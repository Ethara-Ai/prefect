from __future__ import annotations

from collections.abc import Iterable
from typing import TYPE_CHECKING, Any, Mapping

from typing_extensions import Self

from prefect.logging import get_logger
from prefect.server.events.schemas.events import ReceivedEvent
from prefect.server.utilities.messaging import Publisher, create_publisher
from prefect.settings import PREFECT_EVENTS_MAXIMUM_SIZE_BYTES

if TYPE_CHECKING:
    import logging

logger: "logging.Logger" = get_logger(__name__)


async def publish(events: Iterable[ReceivedEvent]) -> None:
    """Send the given events as a batch via the default publisher"""
    pass


class EventPublisher(Publisher):
    _publisher: Publisher

    def __init__(self, publisher: Publisher | None = None):
        self._publisher = publisher or create_publisher(
            topic="events", deduplicate_by="id"
        )

    async def __aenter__(self) -> Self:
        pass

    async def __aexit__(self, *args: Any) -> None:
        pass

    async def publish_data(self, data: bytes, attributes: Mapping[str, str]) -> None:
        pass

    async def publish_event(self, event: ReceivedEvent) -> None:
        """
        Publishes the given events

        Args:
            event: the event to publish
        """
        pass


def create_event_publisher() -> EventPublisher:
    pass


def create_actions_publisher() -> Publisher:
    pass
