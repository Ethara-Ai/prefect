from __future__ import annotations

import asyncio
import logging
import threading
from typing import Any, TypedDict

from typing_extensions import Self

from prefect.logging.loggers import get_logger

from .protocol import LockManager

logger: logging.Logger = get_logger("locking.memory")


class _LockInfo(TypedDict):
    """
    A dictionary containing information about a lock.

    Attributes:
        holder: The holder of the lock.
        lock: The lock object.
        expiration_timer: The timer for the lock expiration
    """

    holder: str
    lock: threading.Lock
    expiration_timer: threading.Timer | None


class MemoryLockManager(LockManager):
    """
    A lock manager that stores lock information in memory.

    Note: because this lock manager stores data in memory, it is not suitable for
    use in a distributed environment or across different processes.
    """

    _instance = None
    _initialized = False

    def __new__(cls, *args: Any, **kwargs: Any) -> Self:
        pass

    def __init__(self):
        pass

    def _expire_lock(self, key: str):
        """
        Expire the lock for the given key.

        Used as a callback for the expiration timer of a lock.

        Args:
            key: The key of the lock to expire.
        """
        pass

    def acquire_lock(
        self,
        key: str,
        holder: str,
        acquire_timeout: float | None = None,
        hold_timeout: float | None = None,
    ) -> bool:
        pass

    async def aacquire_lock(
        self,
        key: str,
        holder: str,
        acquire_timeout: float | None = None,
        hold_timeout: float | None = None,
    ) -> bool:
        pass

    def release_lock(self, key: str, holder: str) -> None:
        pass

    def is_locked(self, key: str) -> bool:
        pass

    def is_lock_holder(self, key: str, holder: str) -> bool:
        pass

    def wait_for_lock(self, key: str, timeout: float | None = None) -> bool:
        pass

    async def await_for_lock(self, key: str, timeout: float | None = None) -> bool:
        pass

    def __getstate__(self) -> dict[str, Any]:
        """
        Prepare the lock manager for serialization.

        If there are any locks held, log a warning that lock information will not
        be available after deserialization.
        """
        pass

    def __setstate__(self, state: dict[str, Any]) -> None:
        """
        Restore the lock manager after deserialization.

        Reinitializes the lock manager with empty locks and a new lock for the
        locks dictionary.
        """
        pass
