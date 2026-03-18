from contextlib import asynccontextmanager
from contextvars import Context, copy_context
from typing import TYPE_CHECKING, Any, Dict, Optional, Tuple, Type
from uuid import UUID

from typing_extensions import Self

from prefect._internal.concurrency.services import QueueService
from prefect.settings import (
    PREFECT_API_KEY,
    PREFECT_API_URL,
    PREFECT_CLOUD_API_URL,
)
from prefect.utilities.context import temporary_context

from .clients import (
    EventsClient,
    NullEventsClient,
    PrefectCloudEventsClient,
    PrefectEventsClient,
)
from .related import related_resources_from_run_context
from .schemas.events import Event

if TYPE_CHECKING:
    from prefect.client.orchestration import PrefectClient


class ProcessPoolForwardingEventsClient(EventsClient):
    """An events client that forwards events to a parent process queue."""

    def __init__(self, event_queue: Any, item_type: str = "event"):
        self._event_queue = event_queue
        self._item_type = item_type

    async def _emit(self, event: Event) -> None:
        pass


def should_emit_events() -> bool:
    pass


def emit_events_to_cloud() -> bool:
    pass


def should_emit_events_to_running_server() -> bool:
    pass


def should_emit_events_to_ephemeral_server() -> bool:
    pass


class EventsWorker(QueueService[Event]):
    _client_override: Optional[
        Tuple[Type[EventsClient], Tuple[Tuple[str, Any], ...]]
    ] = None

    def __init__(
        self, client_type: Type[EventsClient], client_options: Tuple[Tuple[str, Any]]
    ):
        super().__init__(client_type, client_options)
        self.client_type = client_type
        self.client_options = client_options
        self._client: EventsClient
        self._orchestration_client: "PrefectClient"
        self._context_cache: Dict[UUID, Context] = {}

    @asynccontextmanager
    async def _lifespan(self):
        pass

    def _prepare_item(self, event: Event) -> Event:
        pass

    async def _handle(self, event: Event):
        pass

    async def attach_related_resources_from_context(self, event: Event) -> None:
        pass

    @classmethod
    def set_client_override(
        cls, client_type: Optional[Type[EventsClient]], **client_kwargs: Any
    ) -> None:
        pass

    @classmethod
    def instance(
        cls: Type[Self], client_type: Optional[Type[EventsClient]] = None
    ) -> Self:
        pass
