from __future__ import annotations

from typing import TYPE_CHECKING, Protocol

import anyio
import anyio.abc

from prefect.logging import get_logger
from prefect.utilities._infrastructure_exit_codes import get_infrastructure_exit_info

if TYPE_CHECKING:
    from prefect.client.schemas.objects import FlowRun
    from prefect.runner._hook_runner import HookRunner
    from prefect.runner._process_manager import ProcessHandle, ProcessManager
    from prefect.runner._state_proposer import StateProposer


class ProcessStarter(Protocol):
    """Structural typing interface for process-starting strategies.

    Any object with a conforming `.start()` signature qualifies -- no
    inheritance required. Test doubles can use simple AsyncMock or a plain
    async function.

    Contract for `start()`:
    - Call `task_status.started(handle)` BEFORE blocking (signals caller that
      `ProcessHandle` is available before process completes)
    - Block until process exits
    - Return None after process exits
    """

    async def start(
        self,
        flow_run: FlowRun,
        task_status: anyio.abc.TaskStatus[ProcessHandle] = anyio.TASK_STATUS_IGNORED,
    ) -> None: ...


class FlowRunExecutor:
    """Owns full lifecycle for a single flow run execution.

    Constructed fresh per run by the factory above it (Poller or Runner facade).
    Not a pool — one instance per run, discarded after `submit()` completes.

    Concurrency slot management is the caller's responsibility (e.g.
    `ScheduledRunPoller` acquires before spawning and releases after the
    process exits).  This class does not interact with `LimitManager`.

    Lifecycle in `submit()`:
    1. propose_pending — returns False -> return early
    2. already-cancelled precheck — log skip, return early
    3. start process via starter — `task_status.started(handle)` signals caller early
    4. add handle to `process_manager`
    5. block until process exits (starter.start blocks after signaling started)
    6. remove handle from `process_manager` (in finally)
    7. interpret exit code -> propose terminal state (crashed) if non-zero
    8. run crashed hooks if exit was non-zero

    ASYNCEXITSTACK 6-STEP DEPENDENCY ORDER (for Phase 5 `Runner.__aenter__`):
    Entry order (LIFO teardown is exact reverse):
    1. client           -> exits LAST  (underlying connection, needed by all)
    2. process_manager  -> exits 5th   (kills remaining after runs finish)
    3. limit_manager    -> exits 4th   (no deps after runs finish)
    4. event_emitter    -> exits 3rd   (flush events before client closes)
    5. runs_task_group  -> exits 2nd   (wait for in-flight runs)
    6. cancellation_manager -> exits FIRST (stop detection against partial teardown)
    """

    def __init__(
        self,
        *,
        flow_run: FlowRun,
        starter: ProcessStarter,
        process_manager: ProcessManager,
        state_proposer: StateProposer,
        hook_runner: HookRunner,
    ) -> None:
        self._flow_run = flow_run
        self._starter = starter
        self._process_manager = process_manager
        self._state_proposer = state_proposer
        self._hook_runner = hook_runner
        self._logger = get_logger("runner.flow_run_executor")

    async def submit(
        self,
        task_status: anyio.abc.TaskStatus[ProcessHandle] = anyio.TASK_STATUS_IGNORED,
    ) -> None:
        """Execute the full run lifecycle. Returns None.

        Designed to be called via `runs_task_group.start(executor.submit)` so
        the caller receives the `ProcessHandle` before the process exits.

        The starter's `start()` method calls `task_status.started(handle)`
        before blocking until the process exits.  We wrap the outer
        `task_status` so that we can both forward the handle to the caller
        AND capture it locally for exit-code inspection after the process
        exits.
        """
        pass

    async def _start_process(
        self,
        outer_task_status: anyio.abc.TaskStatus[ProcessHandle],
    ) -> ProcessHandle:
        """Start the process and block until it exits.

        Uses an inner task group so that the handle is registered in
        ProcessManager while the process is still alive (not after exit).
        The inner task group's `start()` returns when the starter calls
        `task_status.started(handle)`, at which point we register the
        handle and forward it to the outer caller.  The inner task group
        then waits for the starter coroutine to complete (process exits).

        Returns the `ProcessHandle` after the process has exited.
        """
        pass
