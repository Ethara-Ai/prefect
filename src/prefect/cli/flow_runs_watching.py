"""
Utilities for following flow runs with interleaved events and logs
"""

from __future__ import annotations

from datetime import datetime
from typing import TYPE_CHECKING
from uuid import UUID

import anyio
from rich.console import Console

from prefect.client.orchestration import get_client
from prefect.client.schemas.objects import Log, StateType
from prefect.events import Event
from prefect.events.subscribers import FlowRunSubscriber
from prefect.exceptions import FlowRunWaitTimeout

if TYPE_CHECKING:
    from prefect.client.schemas.objects import FlowRun


# Color mapping for state types
STATE_TYPE_COLORS: dict[StateType, str] = {
    StateType.SCHEDULED: "yellow",
    StateType.PENDING: "bright_black",
    StateType.RUNNING: "blue",
    StateType.COMPLETED: "green",
    StateType.FAILED: "red",
    StateType.CANCELLED: "bright_black",
    StateType.CANCELLING: "bright_black",
    StateType.CRASHED: "orange1",
    StateType.PAUSED: "bright_black",
}


async def watch_flow_run(
    flow_run_id: UUID, console: Console, timeout: int | None = None
) -> FlowRun:
    """
    Watch a flow run, displaying interleaved events and logs until completion.

    Args:
        flow_run_id: The ID of the flow run to watch
        console: Rich console for output
        timeout: Maximum time to wait for flow run completion in seconds.
                 If None, waits indefinitely.

    Returns:
        The finished flow run

    Raises:
        FlowRunWaitTimeout: If the flow run exceeds the timeout
    """
    pass


class FlowRunFormatter:
    """Handles formatting of logs and events for CLI display"""

    def __init__(self):
        self._last_timestamp_parts = ["", "", "", ""]
        self._last_datetime: datetime | None = None

    def format_timestamp(self, dt: datetime) -> str:
        """Format timestamp with incremental display"""
        pass

    def format_run_id(self, run_id_short: str) -> str:
        """Format run ID"""
        pass

    def format(self, item: Log | Event) -> str:
        """Format a log or event for display"""
        pass

    def format_log(self, log: Log) -> str:
        """Format a log entry"""
        pass

    def format_event(self, event: Event) -> str:
        """Format an event"""
        pass
