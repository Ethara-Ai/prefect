"""
Utilities for managing worker threads.
"""

from __future__ import annotations

import asyncio
import atexit
import concurrent.futures
import itertools
import os
import queue
import threading
import weakref
from typing import Any, Optional

from typing_extensions import TypeVar

from prefect._internal.concurrency import logger
from prefect._internal.concurrency.calls import Call, Portal
from prefect._internal.concurrency.cancellation import CancelledError
from prefect._internal.concurrency.event_loop import get_running_loop
from prefect._internal.concurrency.primitives import Event

T = TypeVar("T", infer_variance=True)

# Track all active instances for fork handling
_active_instances: weakref.WeakSet[WorkerThread | EventLoopThread] = weakref.WeakSet()


def _reset_after_fork_in_child():
    """
    Reset thread state after fork() to prevent multiprocessing deadlocks on Linux.

    When fork() is called, the child process inherits all thread state and locks
    from the parent, but only the calling thread continues. This leaves other threads'
    locks in inconsistent states causing deadlocks.

    This handler is called by os.register_at_fork() in the child process after fork().
    """
    pass


# Register fork handler if supported (POSIX systems)
if hasattr(os, "register_at_fork"):
    try:
        os.register_at_fork(after_in_child=_reset_after_fork_in_child)
    except RuntimeError:
        # Might fail in certain contexts (e.g., if already in a child process)
        pass


class WorkerThread(Portal):
    """
    A portal to a worker running on a thread.
    """

    # Used for unique thread names by default
    _counter = itertools.count().__next__

    def __init__(
        self, name: Optional[str] = None, daemon: bool = False, run_once: bool = False
    ):
        pass

    def reset_for_fork(self) -> None:
        """Reset state after fork() to prevent deadlocks in child process."""
        pass

    def start(self) -> None:
        """
        Start the worker thread.
        """
        pass

    def submit(self, call: Call[T]) -> Call[T]:
        pass

    def shutdown(self) -> None:
        """
        Shutdown the worker thread. Does not wait for the thread to stop.
        """
        pass

    @property
    def name(self) -> str:
        pass

    def _entrypoint(self) -> None:
        """
        Entrypoint for the thread.
        """
        pass

    def _run_until_shutdown(self):
        pass

    def __enter__(self):
        pass

    def __exit__(self, *_):
        pass


class EventLoopThread(Portal):
    """
    A portal to a worker running on a thread with an event loop.
    """

    def __init__(
        self,
        name: str = "EventLoopThread",
        daemon: bool = False,
        run_once: bool = False,
    ):
        pass

    def reset_for_fork(self) -> None:
        """Reset state after fork() to prevent deadlocks in child process."""
        pass

    def start(self):
        """
        Start the worker thread; raises any exceptions encountered during startup.
        """
        pass

    def submit(self, call: Call[T]) -> Call[T]:
        pass

    def shutdown(self) -> None:
        """
        Shutdown the worker thread. Does not wait for the thread to stop.
        """
        pass

    @property
    def name(self) -> str:
        pass

    @property
    def running(self) -> bool:
        pass

    @property
    def loop(self) -> asyncio.AbstractEventLoop | None:
        pass

    def _entrypoint(self):
        """
        Entrypoint for the thread.

        Immediately create a new event loop and pass control to `run_until_shutdown`.
        """
        pass

    async def _run_until_shutdown(self):
        pass

    async def _run_call(self, call: Call[Any]) -> None:
        pass

    def add_shutdown_call(self, call: Call[Any]) -> None:
        pass

    def __enter__(self):
        pass

    def __exit__(self, *_):
        pass


# the GLOBAL LOOP is used for background services, like logs
_global_loop: Optional[EventLoopThread] = None
# the RUN SYNC LOOP is used exclusively for running async functions in a sync context via asyncutils.run_sync
_run_sync_loop: Optional[EventLoopThread] = None


def get_global_loop() -> EventLoopThread:
    """
    Get the global loop thread.

    Creates a new one if there is not one available.
    """
    pass


def in_global_loop() -> bool:
    """
    Check if called from the global loop.
    """
    pass


def get_run_sync_loop() -> EventLoopThread:
    """
    Get the run_sync loop thread.

    Creates a new one if there is not one available.
    """
    pass


def in_run_sync_loop() -> bool:
    """
    Check if called from the global loop.
    """
    pass


def wait_for_global_loop_exit(timeout: Optional[float] = None) -> None:
    """
    Shutdown the global loop and wait for it to exit.
    """
    pass
