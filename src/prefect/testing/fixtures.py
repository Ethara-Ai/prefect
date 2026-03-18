import asyncio
import json
import os
import signal
import socket
import subprocess
import sys
from contextlib import contextmanager
from typing import Any, AsyncGenerator, Callable, Generator, List, Optional, Union
from unittest import mock
from unittest.mock import AsyncMock
from uuid import UUID

import anyio
import httpx
import pytest
from starlette.status import WS_1008_POLICY_VIOLATION
from websockets.asyncio.server import (
    Server,
    ServerConnection,
    serve,
)
from websockets.exceptions import ConnectionClosed

from prefect._internal.compatibility.async_dispatch import async_dispatch
from prefect.events import Event
from prefect.events.clients import (
    AssertingEventsClient,
    AssertingPassthroughEventsClient,
)
from prefect.events.filters import EventFilter
from prefect.events.worker import EventsWorker
from prefect.server.api.server import SubprocessASGIServer
from prefect.server.events.pipeline import EventsPipeline
from prefect.settings import (
    PREFECT_API_URL,
    PREFECT_SERVER_ALLOW_EPHEMERAL_MODE,
    PREFECT_SERVER_CSRF_PROTECTION_ENABLED,
    get_current_settings,
    temporary_settings,
)
from prefect.types._datetime import DateTime, now
from prefect.utilities.asyncutils import run_coro_as_sync
from prefect.utilities.processutils import open_process


@pytest.fixture(autouse=True)
def add_prefect_loggers_to_caplog(
    caplog: pytest.LogCaptureFixture,
) -> Generator[None, None, None]:
    pass


def is_port_in_use(port: int) -> bool:
    pass


@pytest.fixture(scope="session")
async def hosted_api_server(
    unused_tcp_port_factory: Callable[[], int],
    test_database_connection_url: Optional[str],
) -> AsyncGenerator[str, None]:
    """
    Runs an instance of the Prefect API server in a subprocess instead of the using the
    ephemeral application.

    Uses the same database as the rest of the tests.

    Yields:
        The API URL
    """
    pass


@pytest.fixture(autouse=True)
def use_hosted_api_server(hosted_api_server: str) -> Generator[str, None, None]:
    """
    Sets `PREFECT_API_URL` to the test session's hosted API endpoint.
    """
    pass


@pytest.fixture
def disable_hosted_api_server() -> Generator[None, None, None]:
    """
    Disables the hosted API server by setting `PREFECT_API_URL` to `None`.
    """
    pass


@pytest.fixture
def enable_ephemeral_server(
    disable_hosted_api_server: None,
) -> Generator[None, None, None]:
    """
    Enables the ephemeral server by setting `PREFECT_SERVER_ALLOW_EPHEMERAL_MODE` to `True`.
    """
    pass


@pytest.fixture
def mock_anyio_sleep(
    monkeypatch: pytest.MonkeyPatch,
) -> Generator[Callable[[float], None], None, None]:
    """
    Mock sleep used to not actually sleep but to set the current time to now + sleep
    delay seconds while still yielding to other tasks in the event loop.

    Provides "assert_sleeps_for" context manager which asserts a sleep time occurred
    within the context while using the actual runtime of the context as a tolerance.
    """
    pass


class Recorder:
    connections: int
    path: Optional[str]
    events: List[Event]
    token: Optional[str]
    filter: Optional[EventFilter]

    def __init__(self):
        self.connections = 0
        self.path = None
        self.events = []


class Puppeteer:
    token: Optional[str]

    hard_auth_failure: bool
    refuse_any_further_connections: bool
    hard_disconnect_after: Optional[UUID]

    outgoing_events: List[Event]

    def __init__(self):
        self.token = None
        self.hard_auth_failure = False
        self.refuse_any_further_connections = False
        self.hard_disconnect_after = None
        self.outgoing_events = []


@pytest.fixture
def recorder() -> Recorder:
    pass


@pytest.fixture
def puppeteer() -> Puppeteer:
    pass


@pytest.fixture
async def events_server(
    unused_tcp_port: int, recorder: Recorder, puppeteer: Puppeteer
) -> AsyncGenerator[Server, None]:
    pass


@pytest.fixture
def events_api_url(events_server: Server, unused_tcp_port: int) -> str:
    pass


@pytest.fixture
def events_cloud_api_url(events_server: Server, unused_tcp_port: int) -> str:
    pass


@pytest.fixture
def mock_should_emit_events(monkeypatch: pytest.MonkeyPatch) -> mock.Mock:
    pass


@pytest.fixture
def asserting_events_worker(
    monkeypatch: pytest.MonkeyPatch,
) -> Generator[EventsWorker, None, None]:
    pass


@pytest.fixture
def asserting_and_emitting_events_worker(
    monkeypatch: pytest.MonkeyPatch,
) -> Generator[EventsWorker, None, None]:
    pass


@pytest.fixture
async def events_pipeline(
    asserting_events_worker: EventsWorker,
) -> AsyncGenerator[EventsPipeline, None]:
    pass


@pytest.fixture
async def emitting_events_pipeline(
    asserting_and_emitting_events_worker: EventsWorker,
) -> AsyncGenerator[EventsPipeline, None]:
    pass


@pytest.fixture
def reset_worker_events(
    asserting_events_worker: EventsWorker,
) -> Generator[None, None, None]:
    pass
