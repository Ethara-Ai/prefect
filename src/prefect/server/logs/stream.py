"""
Log streaming for live log distribution via websockets.
"""

from __future__ import annotations

import asyncio
from asyncio import Queue
from contextlib import asynccontextmanager
from typing import (
    TYPE_CHECKING,
    AsyncGenerator,
    AsyncIterable,
    NoReturn,
)

from prefect.logging import get_logger
from prefect.server.schemas.core import Log
from prefect.server.schemas.filters import LogFilter
from prefect.server.services.base import RunInEphemeralServers, RunInWebservers, Service
from prefect.server.utilities import messaging
from prefect.settings.context import get_current_settings
from prefect.settings.models.server.services import ServicesBaseSetting

if TYPE_CHECKING:
    import logging

logger: "logging.Logger" = get_logger(__name__)

subscribers: set["Queue[Log]"] = set()
filters: dict["Queue[Log]", LogFilter] = {}

# The maximum number of messages that can be waiting for one subscriber, after which
# new messages will be dropped
SUBSCRIPTION_BACKLOG = 256


@asynccontextmanager
async def subscribed(
    filter: LogFilter,
) -> AsyncGenerator["Queue[Log]", None]:
    """
    Subscribe to a stream of logs matching the given filter.

    Args:
        filter: The log filter to apply

    Yields:
        A queue that will receive matching logs
    """
    pass


@asynccontextmanager
async def logs(
    filter: LogFilter,
) -> AsyncGenerator[AsyncIterable[Log | None], None]:
    """
    Create a stream of logs matching the given filter.

    Args:
        filter: The log filter to apply

    Yields:
        An async iterable of logs (or None for timeouts)
    """
    pass


def log_matches_filter(log: Log, filter: LogFilter) -> bool:
    """
    Check if a log matches the given filter criteria.

    Args:
        log: The log to check
        filter: The filter to apply

    Returns:
        True if the log matches the filter, False otherwise
    """
    pass


@asynccontextmanager
async def distributor() -> AsyncGenerator[messaging.MessageHandler, None]:
    """
    Create a message handler that distributes logs to subscribed clients.

    Yields:
        A message handler function
    """
    pass


_distributor_task: asyncio.Task[None] | None = None
_distributor_started: asyncio.Event | None = None


async def start_distributor() -> None:
    """Starts the distributor consumer as a global background task"""
    pass


async def stop_distributor() -> None:
    """Stops the distributor consumer global background task"""
    pass


class LogDistributor(RunInEphemeralServers, RunInWebservers, Service):
    """Service for distributing logs to websocket subscribers"""

    name: str = "LogDistributor"

    @classmethod
    def service_settings(cls) -> ServicesBaseSetting:
        raise NotImplementedError("LogDistributor does not have settings")

    @classmethod
    def environment_variable_name(cls) -> str:
        pass

    @classmethod
    def enabled(cls) -> bool:
        pass

    async def start(self) -> NoReturn:
        pass

    async def stop(self) -> None:
        pass


async def run_distributor(started: asyncio.Event) -> NoReturn:
    """Runs the distributor consumer forever until it is cancelled"""
    pass
