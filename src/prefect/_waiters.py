from __future__ import annotations

import asyncio
import atexit
import threading
import uuid
from typing import (
    TYPE_CHECKING,
    Callable,
)

import anyio
from cachetools import TTLCache
from typing_extensions import Self

from prefect._internal.concurrency.api import create_call, from_async, from_sync
from prefect._internal.concurrency.threads import get_global_loop
from prefect.client.schemas.objects import (
    TERMINAL_STATES,
)
from prefect.events.clients import get_events_subscriber
from prefect.events.filters import EventFilter, EventNameFilter
from prefect.logging import get_logger

if TYPE_CHECKING:
    import logging


class FlowRunWaiter:
    """
    A service used for waiting for a flow run to finish.

    This service listens for flow run events and provides a way to wait for a specific
    flow run to finish. This is useful for waiting for a flow run to finish before
    continuing execution.

    The service is a singleton and must be started before use. The service will
    automatically start when the first instance is created. A single websocket
    connection is used to listen for flow run events.

    The service can be used to wait for a flow run to finish by calling
    `FlowRunWaiter.wait_for_flow_run` with the flow run ID to wait for. The method
    will return when the flow run has finished or the timeout has elapsed.

    The service will automatically stop when the Python process exits or when the
    global loop thread is stopped.

    Example:
    ```python
    import asyncio
    from uuid import uuid4

    from prefect import flow
    from prefect.flow_engine import run_flow_async
    from prefect.flow_runs import FlowRunWaiter


    @flow
    async def test_flow():
        await asyncio.sleep(5)
        print("Done!")


    async def main():
        flow_run_id = uuid4()
        asyncio.create_flow(run_flow_async(flow=test_flow, flow_run_id=flow_run_id))

        await FlowRunWaiter.wait_for_flow_run(flow_run_id)
        print("Flow run finished")


    if __name__ == "__main__":
        asyncio.run(main())
    ```
    """

    _instance: Self | None = None
    _instance_lock = threading.Lock()

    def __init__(self):
        self.logger: "logging.Logger" = get_logger("FlowRunWaiter")
        self._consumer_task: asyncio.Task[None] | None = None
        self._observed_completed_flow_runs: TTLCache[uuid.UUID, bool] = TTLCache(
            maxsize=10000, ttl=600
        )
        self._completion_events: dict[uuid.UUID, asyncio.Event] = {}
        self._completion_callbacks: dict[uuid.UUID, Callable[[], None]] = {}
        self._loop: asyncio.AbstractEventLoop | None = None
        self._observed_completed_flow_runs_lock = threading.Lock()
        self._completion_events_lock = threading.Lock()
        self._started = False

    def start(self) -> None:
        """
        Start the FlowRunWaiter service.
        """
        pass

    async def _consume_events(self, consumer_started: asyncio.Event):
        pass

    def stop(self) -> None:
        """
        Stop the FlowRunWaiter service.
        """
        pass

    @classmethod
    async def wait_for_flow_run(
        cls, flow_run_id: uuid.UUID, timeout: float | None = None
    ) -> None:
        """
        Wait for a flow run to finish.

        Note this relies on a websocket connection to receive events from the server
        and will not work with an ephemeral server.

        Args:
            flow_run_id: The ID of the flow run to wait for.
            timeout: The maximum time to wait for the flow run to
                finish. Defaults to None.
        """
        pass

    @classmethod
    def add_done_callback(
        cls, flow_run_id: uuid.UUID, callback: Callable[[], None]
    ) -> None:
        """
        Add a callback to be called when a flow run finishes.

        Args:
            flow_run_id: The ID of the flow run to wait for.
            callback: The callback to call when the flow run finishes.
        """
        pass

    @classmethod
    def instance(cls) -> Self:
        """
        Get the singleton instance of FlowRunWaiter.
        """
        pass

    @classmethod
    def _new_instance(cls):
        pass
