from __future__ import annotations

import os
import shlex
import subprocess
import sys
from pathlib import Path
from typing import TYPE_CHECKING

import anyio
import anyio.abc

from prefect.runner._process_manager import ProcessHandle
from prefect.settings import get_current_settings
from prefect.utilities.processutils import get_sys_executable, run_process

if TYPE_CHECKING:
    from prefect.client.schemas.objects import FlowRun
    from prefect.runner.storage import RunnerStorage


class EngineCommandStarter:
    """Starts a flow run via `python -m prefect.engine` subprocess.

    Source: runner.py lines 891-965.
    Uses module-level `run_process` reference -- patch the module to override.

    `task_status_handler=lambda p: ProcessHandle(p)` ensures the signaled
    value is a `ProcessHandle`, not a raw `anyio.abc.Process`.
    """

    def __init__(
        self,
        *,
        tmp_dir: Path,
        storage: RunnerStorage | None = None,
        entrypoint: str | None = None,
        command: str | None = None,
        cwd: Path | str | None = None,
        env: dict[str, str | None] | None = None,
        stream_output: bool = True,
        heartbeat_seconds: int | None = None,
    ) -> None:
        self._tmp_dir = tmp_dir
        self._storage = storage
        self._entrypoint = entrypoint
        self._command = command
        self._cwd = cwd
        self._env = env or {}
        self._stream_output = stream_output
        self._heartbeat_seconds = heartbeat_seconds

    async def start(
        self,
        flow_run: FlowRun,
        task_status: anyio.abc.TaskStatus[ProcessHandle] = anyio.TASK_STATUS_IGNORED,
    ) -> None:
        # Assemble command -- mirrors runner.py lines 891-894
        pass
        # run_process blocks until exit; returns when process done
