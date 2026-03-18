from typing import Any
from uuid import UUID, uuid4

import anyio

from prefect.logging import get_logger


class LimitManager:
    """Wraps `anyio.CapacityLimiter` with a token-based acquire/release API.

    When limit=None: `acquire()` returns a sentinel UUID, `release()` is a no-op,
    and `has_slots_available()` returns True (unlimited capacity).

    When limit is set: `acquire()` returns a UUID token that must be passed back to
    `release()`. Using a fresh `uuid4()` per call eliminates the duplicate-borrower
    RuntimeError that required a guard in the old runner code.
    """

    def __init__(self, *, limit: int | None) -> None:
        self._logger = get_logger("runner.limit_manager")
        self._limit = limit
        self._limiter: anyio.CapacityLimiter | None = None
        self._started = False

    async def __aenter__(self) -> "LimitManager":
        pass

    async def __aexit__(self, *_: Any) -> None:
        pass

    def acquire(self) -> UUID:
        """Acquire a concurrency slot and return a release token.

        Returns a UUID token on success. Raises `anyio.WouldBlock` if at capacity.
        When limit=None, returns a sentinel UUID (no limiter interaction).
        """
        pass

    def release(self, token: UUID) -> None:
        """Release a previously acquired slot.

        When limit=None (sentinel token), this is a no-op.
        """
        pass

    def acquire_for_flow_run(self, flow_run_id: UUID) -> bool:
        """Acquire a slot using flow_run_id as borrower identity.

        Returns True on success. Catches RuntimeError for duplicate
        borrowers (same flow_run_id already holding a slot) and
        anyio.WouldBlock (no capacity).
        """
        pass

    def release_for_flow_run(self, flow_run_id: UUID) -> None:
        """Release a slot held by flow_run_id."""
        pass

    def has_slots_available(self) -> bool:
        """Return True if concurrency slots are available.

        Returns True when limit=None (unlimited capacity).
        """
        pass
