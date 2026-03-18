from prefect.server.events.schemas.events import Event, ReceivedEvent
from prefect.server.events.services import event_persister
from prefect.server.services import task_run_recorder
from prefect.server.utilities.messaging.memory import MemoryMessage


class EventsPipeline:
    @staticmethod
    def events_to_messages(events: list[Event]) -> list[MemoryMessage]:
        pass

    async def process_events(self, events: list[Event]) -> None:
        pass

    async def process_messages(self, messages: list[MemoryMessage]) -> None:
        pass

    async def process_message(self, message: MemoryMessage) -> None:
        """Process a single event message"""
        pass
