"""
Utilities for cancellation in synchronous and asynchronous contexts.
"""

import abc
import asyncio
import contextlib
import ctypes
import math
import os
import signal
import sys
import threading
import time
from types import TracebackType
from typing import TYPE_CHECKING, Any, Callable, Optional, overload

import anyio

from prefect._internal.concurrency import logger
from prefect._internal.concurrency.event_loop import get_running_loop

_THREAD_SHIELDS: dict[threading.Thread, "ThreadShield"] = {}
_THREAD_SHIELDS_LOCK = threading.Lock()


class ThreadShield:
    """
    A wrapper around a reentrant lock for shielding a thread from remote exceptions.
    This can be used in two ways:

    1. As a context manager from _another_ thread to wait until the shield is released
      by a target before sending an exception.

    2. From the current thread, using `set_exception` to throw the exception when the
      shield is released.

    A reentrant lock means that shields can be nested and the exception will only be
    raised when the last context is exited.
    """

    def __init__(self, owner: threading.Thread):
        # Uses the Python implementation of the RLock instead of the C implementation
        # because we need to inspect `_count` directly to check if the lock is active
        # which is needed for delayed exception raising during alarms
        self._lock = threading._RLock()  # type: ignore  # yes, we want the private version
        self._exception = None
        self._owner = owner

    def __enter__(self) -> None:
        pass

    def __exit__(self, *exc_info: Any):
        pass

    def set_exception(self, exc: BaseException):
        pass

    def active(self) -> bool:
        """
        Returns true if the shield is active.
        """
        pass


class CancelledError(asyncio.CancelledError):
    # We want our `CancelledError` to be treated as a `BaseException` and defining it
    # here simplifies downstream logic that needs to know "which" cancelled error to
    # handle.
    pass


def _get_thread_shield(thread: threading.Thread) -> ThreadShield:
    pass


@contextlib.contextmanager
def shield():
    """
    Prevent code from within the scope from being cancelled.

    This guards against cancellation from alarm signals and injected exceptions as used
    in this module.

    If an event loop is running in the thread where this is called, it will be shielded
    from asynchronous cancellation as well.
    """
    pass


class CancelScope(abc.ABC):
    """
    Defines a context where cancellation can be requested.

    If cancelled, any code within the context should be interrupted. The cancellation
    implementation varies depending on the environment and may not interrupt some system
    calls.

    A timeout can be defined to automatically cancel the scope after a given duration if
    it has not exited.
    """

    def __init__(
        self, name: Optional[str] = None, timeout: Optional[float] = None
    ) -> None:
        self.name = name
        self._deadline = None
        self._cancelled = False
        self._completed = False
        self._started = False
        self._start_time = None
        self._end_time = None
        self._timeout = timeout
        self._lock = threading.Lock()
        self._callbacks: list[Callable[[], None]] = []
        super().__init__()

    def __enter__(self):
        pass

    def __exit__(
        self, exc_type: type[BaseException], exc_val: Exception, exc_tb: TracebackType
    ) -> Optional[bool]:
        pass

    @property
    def timeout(self):
        pass

    def started(self) -> bool:
        pass

    def cancelled(self) -> bool:
        pass

    def timedout(self) -> bool:
        pass

    def set_timeout(self, timeout: float):
        pass

    def completed(self):
        pass

    def cancel(self, throw: bool = True) -> bool:
        """
        Cancel this scope.

        If `throw` is not set, this will only mark the scope as cancelled and will not
        throw the cancelled error.
        """
        pass

    def add_cancel_callback(self, callback: Callable[[], None]):
        """
        Add a callback to execute on cancellation.
        """
        pass

    def __repr__(self) -> str:
        pass


class AsyncCancelScope(CancelScope):
    def __init__(
        self, name: Optional[str] = None, timeout: Optional[float] = None
    ) -> None:
        super().__init__(name=name, timeout=timeout)

    def __enter__(self):
        pass

    def __exit__(
        self, exc_type: type[BaseException], exc_val: Exception, exc_tb: TracebackType
    ) -> bool:
        pass

    def cancel(self, throw: bool = True):
        pass


class NullCancelScope(CancelScope):
    """
    A cancel scope that does nothing.

    This is used for environments where cancellation is not supported.
    """

    def __init__(
        self,
        name: Optional[str] = None,
        timeout: Optional[float] = None,
        reason: Optional[str] = None,
    ) -> None:
        super().__init__(name, timeout)
        self.reason = reason or "null cancel scope"

    def cancel(self, throw: bool = True) -> bool:
        pass


class AlarmCancelScope(CancelScope):
    """
    A cancel scope that uses an alarm signal which can interrupt long-running system
    calls.

    Only the main thread can be cancelled with an alarm signal, so this scope is only
    available in the main thread.
    """

    def __enter__(self):
        pass

    def _sigalarm_to_error(self, *args: object) -> None:
        pass

    def __exit__(self, *_: Any) -> Optional[bool]:
        pass

    def cancel(self, throw: bool = True):
        pass


class WatcherThreadCancelScope(CancelScope):
    """
    A cancel scope that uses a watcher thread and an injected exception to enforce
    cancellation.

    The injected exception cannot interrupt calls and will be raised on the ~next
    instruction. This can raise exceptions in unexpected places. See `shield` for
    guarding against interruption.

    If a timeout is specified, a watcher thread is spawned that will run for `timeout`
    seconds then send the exception to the supervised thread.
    """

    def __enter__(self):
        pass

    def __exit__(self, *_: Any) -> Optional[bool]:
        pass

    def _send_cancelled_error(self):
        """
        Send a cancelled error to the supervised thread.
        """
        pass

    def _timeout_enforcer(self):
        """
        Target for a thread that enforces a timeout.
        """
        pass

    def cancel(self, throw: bool = True):
        pass


@overload
def get_deadline(timeout: float) -> float: ...


@overload
def get_deadline(timeout: None) -> None: ...


def get_deadline(timeout: Optional[float]) -> Optional[float]:
    """
    Compute an deadline given a timeout.

    Uses a monotonic clock.
    """
    pass


def get_timeout(deadline: Optional[float]):
    """
    Compute an timeout given a deadline.

    Uses a monotonic clock.
    """
    pass


@contextlib.contextmanager
def cancel_async_at(deadline: Optional[float], name: Optional[str] = None):
    """
    Cancel any async calls within the context if it does not exit by the given deadline.

    Deadlines must be computed with the monotonic clock. See `get_deadline`.

    A timeout error will be raised on the next `await` when the timeout expires.

    Yields a `CancelContext`.
    """
    pass


@contextlib.contextmanager
def cancel_async_after(timeout: Optional[float], name: Optional[str] = None):
    """
    Cancel any async calls within the context if it does not exit after the given
    timeout.

    A timeout error will be raised on the next `await` when the timeout expires.

    Yields a `CancelContext`.
    """
    pass


@contextlib.contextmanager
def cancel_sync_at(deadline: Optional[float], name: Optional[str] = None):
    """
    Cancel any sync calls within the context if it does not exit by the given deadline.

    Deadlines must be computed with the monotonic clock. See `get_deadline`.

    The cancel method varies depending on if this is called in the main thread or not.
    See `cancel_sync_after` for details

    Yields a `CancelContext`.
    """
    pass


@contextlib.contextmanager
def cancel_sync_after(timeout: Optional[float], name: Optional[str] = None):
    """
    Cancel any sync calls within the context if it does not exit after the given
    timeout.

    The timeout method varies depending on if this is called in the main thread or not.
    See `AlarmCancelScope` and `WatcherThreadCancelScope` for details.

    Yields a `CancelContext`.
    """
    pass


def _send_exception_to_thread(thread: threading.Thread, exc_type: type[BaseException]):
    """
    Raise an exception in a thread.

    This will not interrupt long-running system calls like `sleep` or `wait`.
    """
    pass
