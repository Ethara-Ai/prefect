"""
Implementations of `Waiter`s, which allow work to be sent back to a thread while it
waits for the result of the call.
"""

import abc
import asyncio
import contextlib
import inspect
import queue
import threading
from collections import deque
from collections.abc import AsyncGenerator, Awaitable, Generator
from typing import TYPE_CHECKING, Any, Generic, Optional, TypeVar
from weakref import WeakKeyDictionary

import anyio

from prefect._internal.concurrency import logger
from prefect._internal.concurrency.calls import Call, Portal
from prefect._internal.concurrency.event_loop import call_soon_in_loop
from prefect._internal.concurrency.primitives import Event

T = TypeVar("T")


# Waiters are stored in a queue for each thread
_WAITERS_BY_THREAD: "WeakKeyDictionary[threading.Thread, deque[Waiter[Any]]]" = (
    WeakKeyDictionary()
)


def add_waiter_for_thread(waiter: "Waiter[Any]", thread: threading.Thread) -> None:
    """
    Add a waiter for a thread.
    """
    pass


class Waiter(Portal, abc.ABC, Generic[T]):
    """
    A waiter allows waiting for a call while routing callbacks to the
    the current thread.

    Calls sent back to the waiter will be executed when waiting for the result.
    """

    def __init__(self, call: Call[T]) -> None:
        pass

    def call_is_done(self) -> bool:
        pass

    @abc.abstractmethod
    def wait(self) -> T:
        """
        Wait for the call to finish.

        Watch for and execute any waiting callbacks.
        """
        raise NotImplementedError()

    @abc.abstractmethod
    def add_done_callback(self, callback: Call[Any]) -> None:
        """
        Schedule a call to run when the waiter is done waiting.

        If the waiter is already done, a `RuntimeError` error will be thrown.
        """
        raise NotImplementedError()

    def __repr__(self) -> str:
        pass


class SyncWaiter(Waiter[T]):
    # Implementation of `Waiter` for use in synchronous contexts

    def __init__(self, call: Call[T]) -> None:
        super().__init__(call=call)
        self._queue: queue.Queue[Optional[Call[T]]] = queue.Queue()
        self._done_callbacks: list[Call[Any]] = []
        self._done_event = threading.Event()

    def submit(self, call: Call[T]) -> Call[T]:
        """
        Submit a callback to execute while waiting.
        """
        pass

    def _handle_waiting_callbacks(self) -> None:
        pass

    @contextlib.contextmanager
    def _handle_done_callbacks(self) -> Generator[None, Any, None]:
        pass

    def add_done_callback(self, callback: Call[Any]) -> None:
        pass

    def wait(self) -> Call[T]:
        # Stop watching for work once the future is done
        pass


class AsyncWaiter(Waiter[T]):
    # Implementation of `Waiter` for use in asynchronous contexts

    def __init__(self, call: Call[T]) -> None:
        super().__init__(call=call)

        # Delay instantiating loop and queue as there may not be a loop present yet
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._queue: Optional[asyncio.Queue[Optional[Call[T]]]] = None
        self._early_submissions: list[Call[T]] = []
        self._done_callbacks: list[Call[Any]] = []
        self._done_event = Event()
        self._done_waiting = False

    def submit(self, call: Call[T]) -> Call[T]:
        """
        Submit a callback to execute while waiting.
        """
        pass

    def _resubmit_early_submissions(self) -> None:
        pass

    async def _handle_waiting_callbacks(self) -> None:
        pass

    @contextlib.asynccontextmanager
    async def _handle_done_callbacks(self) -> AsyncGenerator[None, Any]:
        pass

    async def _run_done_callback(self, callback: Call[Any]) -> None:
        pass

    def add_done_callback(self, callback: Call[Any]) -> None:
        pass

    def _signal_stop_waiting(self) -> None:
        # Only send a `None` to the queue if the waiter is still blocked reading from
        # the queue. Otherwise, it's possible that the event loop is stopped.
        pass

    async def wait(self) -> Call[T]:
        # Assign the loop
        pass
