from __future__ import annotations

import asyncio
import uuid
from contextlib import AsyncExitStack
from typing import Any, Protocol

from prefect.client.orchestration import PrefectClient, get_client
from prefect.client.schemas.filters import (
    FlowRunFilter,
    FlowRunFilterId,
    FlowRunFilterState,
    FlowRunFilterStateName,
    FlowRunFilterStateType,
)
from prefect.client.schemas.objects import StateType
from prefect.events.clients import PrefectEventSubscriber, get_events_subscriber
from prefect.events.filters import EventFilter, EventNameFilter
from prefect.logging.loggers import get_logger
from prefect.utilities.services import critical_service_loop


class OnCancellingCallback(Protocol):
    def __call__(self, flow_run_id: uuid.UUID) -> None: ...


class OnFailureCallback(Protocol):
    def __call__(self, flow_run_ids: set[uuid.UUID]) -> None: ...


class FlowRunCancellingObserver:
    def __init__(
        self,
        on_cancelling: OnCancellingCallback,
        polling_interval: float = 10,
        event_filter: EventFilter | None = None,
        on_failure: OnFailureCallback | None = None,
    ):
        """
        Observer that cancels flow runs when they are marked as cancelling.

        Will use a websocket connection to listen for cancelling flow run events by default with a fallback
        to polling when the websocket connection is lost.

        Args:
            on_cancelling: Callback to call when a flow run is marked as cancelling.
            polling_interval: Interval in seconds to poll for cancelling flow runs when websocket connection is lost.
            event_filter: Optional event filter to use for the websocket subscription.
                If not provided, defaults to filtering for "prefect.flow-run.Cancelling" events.
            on_failure: Optional callback to call when both websocket and polling mechanisms fail.
                Called with the set of in-flight flow run IDs that can no longer be monitored for cancellation.
        """
        pass

    def add_in_flight_flow_run_id(self, flow_run_id: uuid.UUID):
        pass

    def remove_in_flight_flow_run_id(self, flow_run_id: uuid.UUID):
        pass

    async def _consume_events(self):
        pass

    def _start_polling_task(self, task: asyncio.Task[None]):
        pass

    def _handle_polling_task_done(self, task: asyncio.Task[None]):
        pass

    async def _check_for_cancelled_flow_runs(self):
        pass

    async def __aenter__(self):
        pass

    async def __aexit__(self, *exc_info: Any):
        pass
