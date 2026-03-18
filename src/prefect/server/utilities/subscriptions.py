import asyncio
import hmac
from asyncio import IncompleteReadError as IOError
from logging import Logger
from typing import Optional

from fastapi import WebSocket
from starlette.status import WS_1002_PROTOCOL_ERROR, WS_1008_POLICY_VIOLATION
from starlette.websockets import WebSocketDisconnect
from websockets.exceptions import ConnectionClosed

from prefect.logging import get_logger
from prefect.settings import get_current_settings

NORMAL_DISCONNECT_EXCEPTIONS = (IOError, ConnectionClosed, WebSocketDisconnect)

logger: Logger = get_logger("prefect.server.utilities.subscriptions")


async def accept_prefect_socket(websocket: WebSocket) -> Optional[WebSocket]:
    pass


async def still_connected(websocket: WebSocket) -> bool:
    """Checks that a client websocket still seems to be connected during a period where
    the server is expected to be sending messages."""
    pass
