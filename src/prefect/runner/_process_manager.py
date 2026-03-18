import asyncio
import multiprocessing.context
import os
import signal
import sys
from dataclasses import dataclass
from typing import Any, Awaitable, Callable
from uuid import UUID

import anyio
import anyio.abc

from prefect.logging import get_logger


@dataclass
class ProcessHandle:
    _process: anyio.abc.Process | multiprocessing.context.SpawnProcess

    @property
    def pid(self) -> int | None:
        pass

    @property
    def returncode(self) -> int | None:
        pass

    @property
    def raw_process(self) -> anyio.abc.Process | multiprocessing.context.SpawnProcess:
        pass


class ProcessManager:
    def __init__(
        self,
        *,
        on_add: Callable[[UUID], Awaitable[None]] | None = None,
        on_remove: Callable[[UUID], Awaitable[None]] | None = None,
    ) -> None:
        self._logger = get_logger("runner.process_manager")
        self._process_map: dict[UUID, ProcessHandle] = {}
        self._lock: asyncio.Lock | None = None
        self._on_add = on_add
        self._on_remove = on_remove

    @property
    def _process_map_lock(self) -> asyncio.Lock:
        pass

    async def __aenter__(self) -> "ProcessManager":
        pass

    async def __aexit__(self, *_: Any) -> None:
        pass

    async def add(self, flow_run_id: UUID, handle: ProcessHandle) -> None:
        pass

    async def remove(self, flow_run_id: UUID) -> None:
        pass

    def get(self, flow_run_id: UUID) -> ProcessHandle | None:
        pass

    def flow_run_ids(self) -> set[UUID]:
        """Return a snapshot copy of currently tracked flow run IDs.

        Returns a copy to prevent RuntimeError when cancel_all iterates
        while cancel() calls remove() concurrently.
        """
        pass

    async def kill(self, flow_run_id: UUID, grace_seconds: int = 30) -> None:
        pass
