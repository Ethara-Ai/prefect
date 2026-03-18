"""
Primary developer-facing API for concurrency management.
"""

import abc
import asyncio
import concurrent.futures
import contextlib
from collections.abc import Awaitable, Iterable
from contextlib import AbstractContextManager
from typing import Any, Callable, Optional, Union, cast

from typing_extensions import ParamSpec, TypeAlias, TypeVar

from prefect._internal.concurrency.threads import (
    WorkerThread,
    get_global_loop,
    in_global_loop,
)
from prefect._internal.concurrency.waiters import AsyncWaiter, Call, SyncWaiter

P = ParamSpec("P")
T = TypeVar("T", infer_variance=True)
Future = Union[concurrent.futures.Future[T], asyncio.Future[T]]

_SyncOrAsyncCallable: TypeAlias = Callable[P, Union[T, Awaitable[T]]]


def create_call(
    __fn: _SyncOrAsyncCallable[P, T], *args: P.args, **kwargs: P.kwargs
) -> Call[T]:
    pass


def cast_to_call(
    call_like: Union["_SyncOrAsyncCallable[[], T]", Call[T]],
) -> Call[T]:
    pass


class _base(abc.ABC):
    @staticmethod
    @abc.abstractmethod
    def wait_for_call_in_loop_thread(
        __call: Union["_SyncOrAsyncCallable[[], Any]", Call[T]],
        timeout: Optional[float] = None,
        done_callbacks: Optional[Iterable[Call[Any]]] = None,
    ) -> T:
        """
        Schedule a function in the global worker thread and wait for completion.

        Returns the result of the call.
        """
        raise NotImplementedError()

    @staticmethod
    @abc.abstractmethod
    def wait_for_call_in_new_thread(
        __call: Union["_SyncOrAsyncCallable[[], T]", Call[T]],
        timeout: Optional[float] = None,
        done_callbacks: Optional[Iterable[Call[Any]]] = None,
    ) -> T:
        """
        Schedule a function in a new worker thread.

        Returns the result of the call.
        """
        raise NotImplementedError()

    @staticmethod
    def call_soon_in_new_thread(
        __call: Union["_SyncOrAsyncCallable[[], T]", Call[T]],
        timeout: Optional[float] = None,
    ) -> Call[T]:
        """
        Schedule a call for execution in a new worker thread.

        Returns the submitted call.
        """
        pass

    @staticmethod
    def call_soon_in_loop_thread(
        __call: Union["_SyncOrAsyncCallable[[], T]", Call[T]],
        timeout: Optional[float] = None,
    ) -> Call[T]:
        """
        Schedule a call for execution in the global event loop thread.

        Returns the submitted call.
        """
        pass

    @staticmethod
    def call_in_new_thread(
        __call: Union[Callable[[], T], Call[T]], timeout: Optional[float] = None
    ) -> T:
        """
        Run a call in a new worker thread.

        Returns the result of the call.
        """
        raise NotImplementedError()

    @staticmethod
    def call_in_loop_thread(
        __call: Union[Callable[[], Awaitable[T]], Call[T]],
        timeout: Optional[float] = None,
    ) -> T:
        """
        Run a call in the global event loop thread.

        Returns the result of the call.
        """
        raise NotImplementedError()


class from_async(_base):
    @staticmethod
    async def wait_for_call_in_loop_thread(
        __call: Union[Callable[[], Awaitable[T]], Call[T]],
        timeout: Optional[float] = None,
        done_callbacks: Optional[Iterable[Call[Any]]] = None,
        contexts: Optional[Iterable[AbstractContextManager[Any]]] = None,
    ) -> T:
        pass

    @staticmethod
    async def wait_for_call_in_new_thread(
        __call: Union[Callable[[], T], Call[T]],
        timeout: Optional[float] = None,
        done_callbacks: Optional[Iterable[Call[Any]]] = None,
    ) -> T:
        pass

    @staticmethod
    def call_in_new_thread(
        __call: Union[Callable[[], T], Call[T]], timeout: Optional[float] = None
    ) -> Awaitable[T]:
        pass

    @staticmethod
    def call_in_loop_thread(
        __call: Union[Callable[[], Awaitable[T]], Call[T]],
        timeout: Optional[float] = None,
    ) -> Awaitable[T]:
        pass


class from_sync(_base):
    @staticmethod
    def wait_for_call_in_loop_thread(
        __call: Union[
            Callable[[], Awaitable[T]],
            Call[T],
        ],
        timeout: Optional[float] = None,
        done_callbacks: Optional[Iterable[Call[T]]] = None,
        contexts: Optional[Iterable[AbstractContextManager[Any]]] = None,
    ) -> T:
        pass

    @staticmethod
    def wait_for_call_in_new_thread(
        __call: Union[Callable[[], T], Call[T]],
        timeout: Optional[float] = None,
        done_callbacks: Optional[Iterable[Call[T]]] = None,
    ) -> T:
        pass

    @staticmethod
    def call_in_new_thread(
        __call: Union["_SyncOrAsyncCallable[[], T]", Call[T]],
        timeout: Optional[float] = None,
    ) -> T:
        pass

    @staticmethod
    def call_in_loop_thread(
        __call: Union["_SyncOrAsyncCallable[[], T]", Call[T]],
        timeout: Optional[float] = None,
    ) -> Union[Awaitable[T], T]:
        pass
