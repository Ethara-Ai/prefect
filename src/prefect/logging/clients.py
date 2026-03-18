import asyncio
from datetime import timedelta
from types import TracebackType
from typing import (
    TYPE_CHECKING,
    Any,
    MutableMapping,
    Optional,
    Tuple,
    Type,
    cast,
)
from uuid import UUID

import orjson
from cachetools import TTLCache
from prometheus_client import Counter
from typing_extensions import Self
from websockets import Subprotocol
from websockets.asyncio.client import ClientConnection
from websockets.exceptions import (
    ConnectionClosed,
    ConnectionClosedError,
    ConnectionClosedOK,
)

from prefect._internal.websockets import (
    create_ssl_context_for_websocket,
    websocket_connect,
)
from prefect.client._version_checking import check_server_version
from prefect.client.schemas.objects import Log
from prefect.logging import get_logger
from prefect.settings import (
    PREFECT_API_AUTH_STRING,
    PREFECT_API_KEY,
    PREFECT_API_URL,
    PREFECT_CLOUD_API_URL,
    PREFECT_SERVER_ALLOW_EPHEMERAL_MODE,
)
from prefect.types._datetime import now

if TYPE_CHECKING:
    import logging

    from prefect.client.schemas.filters import LogFilter

logger: "logging.Logger" = get_logger(__name__)

LOGS_OBSERVED = Counter(
    "prefect_logs_observed",
    "The number of logs observed by Prefect log subscribers",
    labelnames=["client"],
)
LOG_WEBSOCKET_CONNECTIONS = Counter(
    "prefect_log_websocket_connections",
    (
        "The number of times Prefect log clients have connected to a log stream, "
        "broken down by direction (in/out) and connection (initial/reconnect)"
    ),
    labelnames=["client", "direction", "connection"],
)

SEEN_LOGS_SIZE = 500_000
SEEN_LOGS_TTL = 120


def http_to_ws(url: str) -> str:
    pass


def logs_out_socket_from_api_url(url: str) -> str:
    pass


def _get_api_url_and_key(
    api_url: Optional[str], api_key: Optional[str]
) -> Tuple[str, str]:
    pass


def get_logs_subscriber(
    filter: Optional["LogFilter"] = None,
    reconnection_attempts: int = 10,
) -> "PrefectLogsSubscriber":
    """
    Get a logs subscriber based on the current Prefect configuration.

    Similar to get_events_subscriber, this automatically detects whether
    you're using Prefect Cloud or OSS and returns the appropriate subscriber.
    """
    pass


class PrefectLogsSubscriber:
    """
    Subscribes to a Prefect logs stream, yielding logs as they occur.

    Example:

        from prefect.logging.clients import PrefectLogsSubscriber
        from prefect.client.schemas.filters import LogFilter, LogFilterLevel
        import logging

        filter = LogFilter(level=LogFilterLevel(ge_=logging.INFO))

        async with PrefectLogsSubscriber(filter=filter) as subscriber:
            async for log in subscriber:
                print(log.timestamp, log.level, log.message)

    """

    _websocket: Optional[ClientConnection]
    _filter: "LogFilter"
    _seen_logs: MutableMapping[UUID, bool]

    _api_key: Optional[str]
    _auth_token: Optional[str]

    def __init__(
        self,
        api_url: Optional[str] = None,
        filter: Optional["LogFilter"] = None,
        reconnection_attempts: int = 10,
    ):
        """
        Args:
            api_url: The base URL for a Prefect workspace
            filter: Log filter to apply
            reconnection_attempts: When the client is disconnected, how many times
                the client should attempt to reconnect
        """
        pass

    @property
    def client_name(self) -> str:
        pass

    async def __aenter__(self) -> Self:
        pass

    async def _reconnect(self) -> None:
        pass

    async def __aexit__(
        self,
        exc_type: Optional[Type[BaseException]],
        exc_val: Optional[BaseException],
        exc_tb: Optional[TracebackType],
    ) -> None:
        pass

    def __aiter__(self) -> Self:
        pass

    async def __anext__(self) -> Log:
        pass


class PrefectCloudLogsSubscriber(PrefectLogsSubscriber):
    """Logs subscriber for Prefect Cloud"""

    def __init__(
        self,
        api_url: Optional[str] = None,
        api_key: Optional[str] = None,
        filter: Optional["LogFilter"] = None,
        reconnection_attempts: int = 10,
    ):
        """
        Args:
            api_url: The base URL for a Prefect Cloud workspace
            api_key: The API key of an actor with the see_flows scope
            filter: Log filter to apply
            reconnection_attempts: When the client is disconnected, how many times
                the client should attempt to reconnect
        """
        pass
