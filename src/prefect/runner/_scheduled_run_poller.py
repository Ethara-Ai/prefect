from __future__ import annotations

import datetime
from functools import partial
from typing import TYPE_CHECKING, Protocol
from uuid import UUID

import anyio
import anyio.abc

from prefect.logging import get_logger
from prefect.runner._flow_run_executor import FlowRunExecutor, ProcessStarter
from prefect.types._datetime import now
from prefect.utilities.services import critical_service_loop

if TYPE_CHECKING:
    from prefect.client.orchestration import PrefectClient
    from prefect.client.schemas.objects import FlowRun
    from prefect.runner._cancellation_manager import CancellationManager
    from prefect.runner._deployment_registry import DeploymentRegistry
    from prefect.runner._hook_runner import HookRunner
    from prefect.runner._limit_manager import LimitManager
    from prefect.runner._process_manager import ProcessManager
    from prefect.runner._state_proposer import StateProposer
    from prefect.runner.storage import RunnerStorage


class StarterResolver(Protocol):
    """Factory producing a `ProcessStarter` for a given FlowRun.

    Injected into `ScheduledRunPoller` as a constructor argument.
    The Runner closes over `DeploymentRegistry` when building this callable.
    Raise `RuntimeError` for unknown deployments -- unknown is a programming error.
    """

    def __call__(self, flow_run: FlowRun) -> ProcessStarter: ...


class ScheduledRunPoller:
    """Orchestrates the poll-submit loop for scheduled flow runs.

    Owns the scheduling poll cycle, storage pull loops, `run_once` single-execution
    mode, and delegates per-run execution to `FlowRunExecutor` via a
    `resolve_starter` factory.
    """

    def __init__(
        self,
        *,
        query_seconds: float,
        prefetch_seconds: float,
        client: PrefectClient,
        limit_manager: LimitManager,
        deployment_registry: DeploymentRegistry,
        resolve_starter: StarterResolver,
        runs_task_group: anyio.abc.TaskGroup,
        storage_objs: list[RunnerStorage],
        process_manager: ProcessManager,
        state_proposer: StateProposer,
        hook_runner: HookRunner,
        cancellation_manager: CancellationManager,
    ) -> None:
        self._query_seconds = query_seconds
        self._prefetch_seconds = prefetch_seconds
        self._client = client
        self._limit_manager = limit_manager
        self._deployment_registry = deployment_registry
        self._resolve_starter = resolve_starter
        self._runs_task_group = runs_task_group
        self._storage_objs = storage_objs
        self._process_manager = process_manager
        self._state_proposer = state_proposer
        self._hook_runner = hook_runner
        self._cancellation_manager = cancellation_manager

        self._submitting_flow_run_ids: set[UUID] = set()
        self.last_polled: datetime.datetime | None = None
        self.stopping: bool = False
        self._logger = get_logger("runner")

    async def _get_scheduled_flow_runs(self) -> list[FlowRun]:
        """Query the API for scheduled flow runs across all registered deployments."""
        pass

    async def _get_and_submit_flow_runs(
        self,
        task_group: anyio.abc.TaskGroup | None = None,
    ) -> None:
        """Poll for scheduled runs and submit them for execution.

        When `task_group` is provided (e.g. from `run_once`), submissions are
        spawned into that group. Otherwise the instance-level `_runs_task_group`
        is used.
        """
        pass

    async def _submit_scheduled_flow_runs(
        self,
        flow_run_response: list[FlowRun],
        task_group: anyio.abc.TaskGroup,
    ) -> None:
        """Sort runs by schedule time and submit as many as capacity allows."""
        pass

    async def _submit_run(
        self,
        flow_run: FlowRun,
        task_group: anyio.abc.TaskGroup,
        slot_token: UUID,
    ) -> None:
        """Resolve a starter and delegate to `FlowRunExecutor` for a single run.

        ID was added by `_submit_scheduled_flow_runs` before `start_soon`.
        Remove it in finally -- whether submission succeeds or fails or is cancelled.

        The `slot_token` was acquired by the caller (`_submit_scheduled_flow_runs`).
        This method owns the full slot lifecycle: it releases the token in its
        finally block after the executor completes (process exits) or on any error.
        `FlowRunExecutor` has no knowledge of `LimitManager`.
        """
        pass

    async def run(self) -> None:
        """Start storage pull loops and the scheduling poll loop.

        Loops run indefinitely inside a local task group until cancelled.
        """
        pass

    async def run_once(self) -> None:
        """Execute a single poll-submit cycle and wait for all runs to complete.

        No storage loops -- locked decision. Opens a scoped task group so that
        all `executor.submit` tasks complete before `run_once` returns, meaning
        all processes have exited (terminal state reached).
        """
        pass
