from __future__ import annotations

import asyncio
import inspect
import os
import signal
import socket
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import AsyncExitStack
from contextvars import copy_context
from typing import TYPE_CHECKING, Any, Optional
from uuid import UUID

import anyio
import anyio.abc
import uvicorn
from exceptiongroup import BaseExceptionGroup  # novermin
from fastapi import FastAPI
from typing_extensions import ParamSpec, Self, TypeVar
from websockets.exceptions import InvalidStatus

import prefect.types._datetime
from prefect import Task
from prefect._internal.compatibility.async_dispatch import async_dispatch
from prefect._internal.compatibility.blocks import call_explicitly_async_block_method
from prefect._internal.concurrency.api import create_call, from_sync
from prefect.cache_policies import DEFAULT, NO_CACHE
from prefect.client.orchestration import get_client
from prefect.client.schemas.objects import TaskRun
from prefect.client.subscriptions import Subscription
from prefect.logging.loggers import get_logger
from prefect.results import (
    ResultRecord,
    ResultRecordMetadata,
    ResultStore,
    get_or_create_default_task_scheduling_storage,
)
from prefect.settings import get_current_settings
from prefect.states import Pending
from prefect.task_engine import run_task_async, run_task_sync
from prefect.types import DateTime
from prefect.utilities.annotations import NotSet
from prefect.utilities.asyncutils import asyncnullcontext
from prefect.utilities.engine import emit_task_run_state_change_event
from prefect.utilities.processutils import (
    _register_signal,  # pyright: ignore[reportPrivateUsage]
)
from prefect.utilities.services import start_client_metrics_server
from prefect.utilities.timeout import timeout_async
from prefect.utilities.urls import url_for

if TYPE_CHECKING:
    import logging

logger: "logging.Logger" = get_logger("task_worker")

P = ParamSpec("P")
R = TypeVar("R", infer_variance=True)


class StopTaskWorker(Exception):
    """Raised when the task worker is stopped."""

    pass


def should_try_to_read_parameters(task: Task[P, R], task_run: TaskRun) -> bool:
    """Determines whether a task run should read parameters from the result store."""
    pass


class TaskWorker:
    """This class is responsible for serving tasks that may be executed in the background
    by a task runner via the traditional engine machinery.

    When `start()` is called, the task worker will open a websocket connection to a
    server-side queue of scheduled task runs. When a scheduled task run is found, the
    scheduled task run is submitted to the engine for execution with a minimal `EngineContext`
    so that the task run can be governed by orchestration rules.

    Args:
        - tasks: A list of tasks to serve. These tasks will be submitted to the engine
            when a scheduled task run is found.
        - limit: The maximum number of tasks that can be run concurrently. Defaults to 10.
            Pass `None` to remove the limit.
    """

    def __init__(
        self,
        *tasks: Task[P, R],
        limit: int | None = 10,
    ):
        pass

    @property
    def client_id(self) -> str:
        pass

    @property
    def started_at(self) -> Optional[DateTime]:
        pass

    @property
    def started(self) -> bool:
        pass

    @property
    def limit(self) -> Optional[int]:
        pass

    @property
    def current_tasks(self) -> Optional[int]:
        pass

    @property
    def available_tasks(self) -> Optional[int]:
        pass

    def handle_sigterm(self, signum: int, frame: object) -> None:
        """
        Shuts down the task worker when a SIGTERM is received.
        """
        pass

    async def astart(self, timeout: Optional[float] = None) -> None:
        """
        Starts a task worker, which runs the tasks provided in the constructor.

        Args:
            timeout: If provided, the task worker will exit after the given number of
                seconds. Defaults to None, meaning the task worker will run indefinitely.
        """
        pass

    @async_dispatch(astart)
    def start(self, timeout: Optional[float] = None) -> None:
        """
        Starts a task worker, which runs the tasks provided in the constructor.

        Args:
            timeout: If provided, the task worker will exit after the given number of
                seconds. Defaults to None, meaning the task worker will run indefinitely.
        """
        pass

    async def astop(self) -> None:
        """Stops the task worker's polling cycle."""
        pass

    @async_dispatch(astop)
    def stop(self) -> None:
        """Stops the task worker's polling cycle."""
        pass

    async def _acquire_token(self, task_run_id: UUID) -> bool:
        pass

    def _release_token(self, task_run_id: UUID) -> bool:
        pass

    async def _subscribe_to_task_scheduling(self):
        pass

    async def _safe_submit_scheduled_task_run(self, task_run: TaskRun):
        pass

    async def _submit_scheduled_task_run(self, task_run: TaskRun):
        pass

    async def execute_task_run(self, task_run: TaskRun) -> None:
        """Execute a task run in the task worker."""
        pass

    async def __aenter__(self) -> Self:
        pass

    async def __aexit__(self, *exc_info: Any) -> None:
        pass


def create_status_server(task_worker: TaskWorker) -> FastAPI:
    pass


async def aserve(
    *tasks: Task[P, R],
    limit: Optional[int] = 10,
    status_server_port: Optional[int] = None,
    timeout: Optional[float] = None,
) -> None:
    """Serve the provided tasks so that their runs may be submitted to
    and executed in the engine. Tasks do not need to be within a flow run context to be
    submitted. You must `.submit` the same task object that you pass to `serve`.

    Args:
        - tasks: A list of tasks to serve. When a scheduled task run is found for a
            given task, the task run will be submitted to the engine for execution.
        - limit: The maximum number of tasks that can be run concurrently. Defaults to 10.
            Pass `None` to remove the limit.
        - status_server_port: An optional port on which to start an HTTP server
            exposing status information about the task worker. If not provided, no
            status server will run.
        - timeout: If provided, the task worker will exit after the given number of
            seconds. Defaults to None, meaning the task worker will run indefinitely.

    Example:
        ```python
        from prefect import task
        from prefect.task_worker import serve

        @task(log_prints=True)
        def say(message: str):
            print(message)

        @task(log_prints=True)
        def yell(message: str):
            print(message.upper())

        # starts a long-lived process that listens for scheduled runs of these tasks
        await aserve(say, yell)
        ```
    """
    pass


@async_dispatch(aserve)
def serve(
    *tasks: Task[P, R],
    limit: Optional[int] = 10,
    status_server_port: Optional[int] = None,
    timeout: Optional[float] = None,
) -> None:
    """Serve the provided tasks so that their runs may be submitted to
    and executed in the engine. Tasks do not need to be within a flow run context to be
    submitted. You must `.submit` the same task object that you pass to `serve`.

    Args:
        - tasks: A list of tasks to serve. When a scheduled task run is found for a
            given task, the task run will be submitted to the engine for execution.
        - limit: The maximum number of tasks that can be run concurrently. Defaults to 10.
            Pass `None` to remove the limit.
        - status_server_port: An optional port on which to start an HTTP server
            exposing status information about the task worker. If not provided, no
            status server will run.
        - timeout: If provided, the task worker will exit after the given number of
            seconds. Defaults to None, meaning the task worker will run indefinitely.

    Example:
        ```python
        from prefect import task
        from prefect.task_worker import serve

        @task(log_prints=True)
        def say(message: str):
            print(message)

        @task(log_prints=True)
        def yell(message: str):
            print(message.upper())

        # starts a long-lived process that listens for scheduled runs of these tasks
        serve(say, yell)
        ```
    """
    pass


async def store_parameters(
    result_store: ResultStore, identifier: UUID, parameters: dict[str, Any]
) -> None:
    """Store parameters for a task run in the result store.

    Args:
        result_store: The result store to store the parameters in.
        identifier: The identifier of the task run.
        parameters: The parameters to store.
    """
    pass


async def read_parameters(
    result_store: ResultStore, identifier: UUID
) -> dict[str, Any]:
    """Read parameters for a task run from the result store.

    Args:
        result_store: The result store to read the parameters from.
        identifier: The identifier of the task run.

    Returns:
        The parameters for the task run.
    """
    pass
