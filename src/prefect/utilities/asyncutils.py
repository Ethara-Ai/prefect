"""
Utilities for interoperability with async functions and workers from various contexts.
"""

import asyncio
import inspect
import threading
import warnings
from collections.abc import AsyncGenerator, Awaitable, Coroutine
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from contextvars import ContextVar
from functools import partial, wraps
from logging import Logger
from typing import TYPE_CHECKING, Any, Callable, NoReturn, Optional, Union, overload
from uuid import UUID, uuid4

import anyio
import anyio.abc
import anyio.from_thread
import anyio.to_thread
import sniffio
from typing_extensions import (
    Literal,
    ParamSpec,
    Self,
    TypeAlias,
    TypeGuard,
    TypeVar,
    TypeVarTuple,
    Unpack,
)

from prefect._internal.concurrency.api import cast_to_call, from_sync
from prefect._internal.concurrency.threads import (
    get_run_sync_loop,
    in_run_sync_loop,
)
from prefect.logging import get_logger

T = TypeVar("T")
P = ParamSpec("P")
R = TypeVar("R", infer_variance=True)
F = TypeVar("F", bound=Callable[..., Any])
Async = Literal[True]
Sync = Literal[False]
A = TypeVar("A", Async, Sync, covariant=True)
PosArgsT = TypeVarTuple("PosArgsT")

_SyncOrAsyncCallable: TypeAlias = Callable[P, Union[R, Awaitable[R]]]

# Global references to prevent garbage collection for `add_event_loop_shutdown_callback`
EVENT_LOOP_GC_REFS: dict[int, AsyncGenerator[None, Any]] = {}


RUNNING_IN_RUN_SYNC_LOOP_FLAG = ContextVar("running_in_run_sync_loop", default=False)
RUNNING_ASYNC_FLAG = ContextVar("run_async", default=False)
BACKGROUND_TASKS: set[asyncio.Task[Any]] = set()
background_task_lock: threading.Lock = threading.Lock()

# Thread-local storage to keep track of worker thread state
_thread_local = threading.local()

logger: Logger = get_logger()


_prefect_thread_limiter: Optional[anyio.CapacityLimiter] = None


def get_thread_limiter() -> anyio.CapacityLimiter:
    pass


def is_async_fn(
    func: _SyncOrAsyncCallable[P, R],
) -> TypeGuard[Callable[P, Coroutine[Any, Any, Any]]]:
    """
    Returns `True` if a function returns a coroutine.

    See https://github.com/microsoft/pyright/issues/2142 for an example use
    """
    pass


def is_async_gen_fn(
    func: Callable[P, Any],
) -> TypeGuard[Callable[P, AsyncGenerator[Any, Any]]]:
    """
    Returns `True` if a function is an async generator.
    """
    pass


def create_task(coroutine: Coroutine[Any, Any, R]) -> asyncio.Task[R]:
    """
    Replacement for asyncio.create_task that will ensure that tasks aren't
    garbage collected before they complete. Allows for "fire and forget"
    behavior in which tasks can be created and the application can move on.
    Tasks can also be awaited normally.

    See https://docs.python.org/3/library/asyncio-task.html#asyncio.create_task
    for details (and essentially this implementation)
    """
    pass


@overload
def run_coro_as_sync(
    coroutine: Coroutine[Any, Any, R],
    *,
    force_new_thread: bool = ...,
    wait_for_result: Literal[True] = ...,
) -> R: ...


@overload
def run_coro_as_sync(
    coroutine: Coroutine[Any, Any, R],
    *,
    force_new_thread: bool = ...,
    wait_for_result: Literal[False] = False,
) -> R: ...


def run_coro_as_sync(
    coroutine: Coroutine[Any, Any, R],
    *,
    force_new_thread: bool = False,
    wait_for_result: bool = True,
) -> Optional[R]:
    """
    Runs a coroutine from a synchronous context, as if it were a synchronous
    function.

    The coroutine is scheduled to run in the "run sync" event loop, which is
    running in its own thread and is started the first time it is needed. This
    allows us to share objects like async httpx clients among all coroutines
    running in the loop.

    If run_sync is called from within the run_sync loop, it will run the
    coroutine in a new thread, because otherwise a deadlock would occur. Note
    that this behavior should not appear anywhere in the Prefect codebase or in
    user code.

    Args:
        coroutine (Awaitable): The coroutine to be run as a synchronous function.
        force_new_thread (bool, optional): If True, the coroutine will always be run in a new thread.
            Defaults to False.
        wait_for_result (bool, optional): If True, the function will wait for the coroutine to complete
            and return the result. If False, the function will submit the coroutine to the "run sync"
            event loop and return immediately, where it will eventually be run. Defaults to True.

    Returns:
        The result of the coroutine if wait_for_result is True, otherwise None.
    """
    pass


async def run_sync_in_worker_thread(
    __fn: Callable[P, R], *args: P.args, **kwargs: P.kwargs
) -> R:
    """
    Runs a sync function in a new worker thread so that the main thread's event loop
    is not blocked.

    Unlike the anyio function, this defaults to a cancellable thread and does not allow
    passing arguments to the anyio function so users can pass kwargs to their function.

    Note that cancellation of threads will not result in interrupted computation, the
    thread may continue running — the outcome will just be ignored.
    """
    pass


def call_with_mark(call: Callable[..., R]) -> R:
    pass


def run_async_from_worker_thread(
    __fn: Callable[P, Awaitable[R]], *args: P.args, **kwargs: P.kwargs
) -> R:
    """
    Runs an async function in the main thread's event loop, blocking the worker
    thread until completion
    """
    pass


def run_async_in_new_loop(
    __fn: Callable[P, Awaitable[R]], *args: P.args, **kwargs: P.kwargs
) -> R:
    pass


def mark_as_worker_thread() -> None:
    pass


def in_async_worker_thread() -> bool:
    pass


def in_async_main_thread() -> bool:
    pass


def sync_compatible(
    async_fn: Callable[P, Coroutine[Any, Any, R]],
) -> Callable[P, Union[R, Coroutine[Any, Any, R]]]:
    """
    Converts an async function into a dual async and sync function.

    When the returned function is called, we will attempt to determine the best way
    to enter the async function.

    - If in a thread with a running event loop, we will return the coroutine for the
        caller to await. This is normal async behavior.
    - If in a blocking worker thread with access to an event loop in another thread, we
        will submit the async method to the event loop.
    - If we cannot find an event loop, we will create a new one and run the async method
        then tear down the loop.

    Note: Type checkers will infer functions decorated with `@sync_compatible` are synchronous. If
    you want to use the decorated function in an async context, you will need to ignore the types
    and "cast" the return type to a coroutine. For example:
    ```
    python result: Coroutine = sync_compatible(my_async_function)(arg1, arg2) # type: ignore
    ```
    """
    pass


@overload
def asyncnullcontext(
    value: None = None, *args: Any, **kwargs: Any
) -> AbstractAsyncContextManager[None, None]: ...


@overload
def asyncnullcontext(
    value: R, *args: Any, **kwargs: Any
) -> AbstractAsyncContextManager[R, None]: ...


@asynccontextmanager
async def asyncnullcontext(
    value: Optional[R] = None, *args: Any, **kwargs: Any
) -> AsyncGenerator[Any, Optional[R]]:
    pass


def sync(__async_fn: Callable[P, Awaitable[T]], *args: P.args, **kwargs: P.kwargs) -> T:
    """
    Call an async function from a synchronous context. Block until completion.

    If in an asynchronous context, we will run the code in a separate loop instead of
    failing but a warning will be displayed since this is not recommended.
    """
    pass


async def add_event_loop_shutdown_callback(
    coroutine_fn: Callable[[], Awaitable[Any]],
) -> None:
    """
    Adds a callback to the given callable on event loop closure. The callable must be
    a coroutine function. It will be awaited when the current event loop is shutting
    down.

    Requires use of `asyncio.run()` which waits for async generator shutdown by
    default or explicit call of `asyncio.shutdown_asyncgens()`. If the application
    is entered with `asyncio.run_until_complete()` and the user calls
    `asyncio.close()` without the generator shutdown call, this will not trigger
    callbacks.

    asyncio does not provided _any_ other way to clean up a resource when the event
    loop is about to close.
    """
    pass


class GatherIncomplete(RuntimeError):
    """Used to indicate retrieving gather results before completion"""


class GatherTaskGroup(anyio.abc.TaskGroup):
    """
    A task group that gathers results.

    AnyIO does not include `gather` support. This class extends the `TaskGroup`
    interface to allow simple gathering.

    See https://github.com/agronholm/anyio/issues/100

    This class should be instantiated with `create_gather_task_group`.
    """

    def __init__(self, task_group: anyio.abc.TaskGroup):
        self._results: dict[UUID, Any] = {}
        # The concrete task group implementation to use
        self._task_group: anyio.abc.TaskGroup = task_group

    async def _run_and_store(
        self,
        key: UUID,
        fn: Callable[[Unpack[PosArgsT]], Awaitable[Any]],
        *args: Unpack[PosArgsT],
    ) -> None:
        pass

    def start_soon(  # pyright: ignore[reportIncompatibleMethodOverride]
        self,
        func: Callable[[Unpack[PosArgsT]], Awaitable[Any]],
        *args: Unpack[PosArgsT],
        name: object = None,
    ) -> UUID:
        pass

    async def start(self, func: object, *args: object, name: object = None) -> NoReturn:
        """
        Since `start` returns the result of `task_status.started()` but here we must
        return the key instead, we just won't support this method for now.
        """
        raise RuntimeError("`GatherTaskGroup` does not support `start`.")

    def get_result(self, key: UUID) -> Any:
        pass

    async def __aenter__(self) -> Self:
        pass

    async def __aexit__(self, *tb: Any) -> Optional[bool]:  # pyright: ignore[reportIncompatibleMethodOverride]
        pass


def create_gather_task_group() -> GatherTaskGroup:
    """Create a new task group that gathers results"""
    pass


async def gather(*calls: Callable[[], Coroutine[Any, Any, T]]) -> list[T]:
    """
    Run calls concurrently and gather their results.

    Unlike `asyncio.gather` this expects to receive _callables_ not _coroutines_.
    This matches `anyio` semantics.
    """
    pass


class LazySemaphore:
    def __init__(self, initial_value_func: Callable[[], int]) -> None:
        self._semaphore: Optional[asyncio.Semaphore] = None
        self._initial_value_func = initial_value_func

    async def __aenter__(self) -> asyncio.Semaphore:
        pass

    async def __aexit__(self, *args: Any) -> None:
        pass

    def _initialize_semaphore(self) -> None:
        pass
