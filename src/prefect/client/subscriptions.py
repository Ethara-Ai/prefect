import asyncio
from collections.abc import Iterable
from logging import Logger
from typing import Any, Generic, Optional, TypeVar

import orjson
import websockets
import websockets.asyncio.client
import websockets.exceptions
from starlette.status import WS_1008_POLICY_VIOLATION
from typing_extensions import Self

from prefect._internal.schemas.bases import IDBaseModel
from prefect._internal.websockets import websocket_connect
from prefect.logging import get_logger
from prefect.settings import get_current_settings

logger: Logger = get_logger(__name__)

S = TypeVar("S", bound=IDBaseModel)


class Subscription(Generic[S]):
    def __init__(
        self,
        model: type[S],
        path: str,
        keys: Iterable[str],
        client_id: Optional[str] = None,
        base_url: Optional[str] = None,
    ):
        pass

    def __aiter__(self) -> Self:
        pass

    @property
    def websocket(self) -> websockets.asyncio.client.ClientConnection:
        pass

    async def __anext__(self) -> S:
        pass

    async def _ensure_connected(self):
        pass

    def __repr__(self) -> str:
        pass
