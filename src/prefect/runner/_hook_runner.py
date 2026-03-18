from __future__ import annotations

from typing import TYPE_CHECKING, Any, Awaitable, Callable

from prefect._internal.concurrency.api import create_call, from_async
from prefect.logging.loggers import flow_run_logger
from prefect.utilities._engine import get_hook_name
from prefect.utilities.asyncutils import is_async_fn

if TYPE_CHECKING:
    from prefect.client.schemas.objects import FlowRun
    from prefect.flows import Flow
    from prefect.states import State


async def _run_hooks(
    hooks: list[Any],
    flow_run: FlowRun,
    flow: Flow[..., Any],
    state: State,
) -> None:
    """Execute hooks sequentially. Log ERROR on failure and continue to remaining hooks."""
    pass


class HookRunner:
    """Executes on_cancellation and on_crashed hooks via an injected flow resolver.

    Stateless service — no `__aenter__`/`__aexit__`. Dependencies injected
    via keyword-only constructor arguments.
    """

    def __init__(
        self,
        *,
        resolve_flow: Callable[[FlowRun], Awaitable[Flow[Any, Any]]],
    ) -> None:
        self._resolve_flow = resolve_flow

    async def run_cancellation_hooks(self, flow_run: FlowRun, state: State) -> None:
        """Run on_cancellation hooks. No-op if state is not cancelling.
        Swallows flow resolution errors with a WARNING log."""
        pass

    async def run_crashed_hooks(self, flow_run: FlowRun, state: State) -> None:
        """Run on_crashed hooks. No-op if state is not crashed.
        Swallows flow resolution errors with a WARNING log."""
        pass
