from __future__ import annotations

from typing import TYPE_CHECKING, Any

from prefect.client.schemas.objects import StateType
from prefect.exceptions import Abort, ObjectNotFound
from prefect.logging import get_logger
from prefect.states import AwaitingRetry, Crashed, Pending, exception_to_failed_state
from prefect.utilities.engine import propose_state, propose_state_sync

if TYPE_CHECKING:
    from prefect.client.orchestration import PrefectClient, SyncPrefectClient
    from prefect.client.schemas.objects import FlowRun
    from prefect.states import State


class StateProposer:
    """Encapsulates all API state-transition proposals for flow runs.

    Stateless service — no `__aenter__`/`__aexit__`. Dependencies injected via
    keyword-only constructor arguments.
    """

    def __init__(
        self,
        *,
        client: PrefectClient,
    ) -> None:
        self._client = client
        self._logger = get_logger("runner.state_proposer")

    async def propose_pending(self, flow_run: FlowRun) -> bool:
        """Propose Pending state. Returns True if ready to submit, False if aborted/rejected."""
        pass

    async def propose_crashed(
        self, flow_run: FlowRun, message: str
    ) -> State[Any] | None:
        """Propose Crashed state. Returns new state on success, None otherwise."""
        pass

    async def propose_failed(self, flow_run: FlowRun, exc: Exception) -> None:
        """Propose Failed state. Abort is swallowed (already failed). Logs other errors."""
        pass

    async def propose_cancelled(
        self,
        flow_run: FlowRun,
        state_updates: dict[str, Any] | None = None,
    ) -> None:
        """Propose a Cancelled terminal state for a flow run.

        Applies `state_updates` on top of the flow run's current state via
        `model_copy`. If the flow run has no state, logs a warning and returns.
        """
        pass

    def propose_awaiting_retry_sync(
        self,
        flow_run: FlowRun,
        sync_client: SyncPrefectClient,
    ) -> None:
        """Sync method for SIGTERM signal handler boundary.

        Caller creates and manages `sync_client` lifecycle. Exceptions propagate
        to caller — the `handle_sigterm` caller is responsible for catching.
        """
        pass
