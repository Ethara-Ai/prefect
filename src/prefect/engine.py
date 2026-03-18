from __future__ import annotations

import os
import sys
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, Callable
from uuid import UUID

from prefect._internal.compatibility.migration import getattr_migration
from prefect.exceptions import (
    Abort,
    Pause,
)
from prefect.logging.loggers import (
    get_logger,
)
from prefect.utilities.asyncutils import (
    run_coro_as_sync,
)

if TYPE_CHECKING:
    import logging

    from prefect.client.schemas.objects import FlowRun
    from prefect.flows import Flow
    from prefect.logging.loggers import LoggingAdapter

engine_logger: "logging.Logger" = get_logger("engine")


@contextmanager
def handle_engine_signals(flow_run_id: UUID | None = None):
    """
    Handle signals from the orchestrator to abort or pause the flow run or otherwise
    handle unexpected exceptions.

    This context manager will handle exiting the process depending on the signal received.

    Args:
        flow_run_id: The ID of the flow run to handle signals for.

    Example:
        ```python
        from prefect import flow
        from prefect.engine import handle_engine_signals
        from prefect.flow_engine import run_flow

        @flow
        def my_flow():
            print("Hello, world!")

        with handle_engine_signals():
            run_flow(my_flow)
        ```
    """
    pass


if __name__ == "__main__":
    try:
        flow_run_id: UUID = UUID(
            sys.argv[1] if len(sys.argv) > 1 else os.environ.get("PREFECT__FLOW_RUN_ID")
        )
    except Exception:
        engine_logger.error(
            f"Invalid flow run id. Received arguments: {sys.argv}", exc_info=True
        )
        exit(1)

    with handle_engine_signals(flow_run_id):
        from prefect.flow_engine import (
            flow_run_logger,
            load_flow,
            load_flow_run,
            run_flow,
        )
        from prefect.telemetry._metrics import RunMetrics

        flow_run: "FlowRun" = load_flow_run(flow_run_id=flow_run_id)
        run_logger: "LoggingAdapter" = flow_run_logger(flow_run=flow_run)

        try:
            flow: "Flow[..., Any]" = load_flow(flow_run)
        except Exception:
            run_logger.error(
                "Unexpected exception encountered when trying to load flow",
                exc_info=True,
            )
            raise

        # run the flow
        with RunMetrics(flow_run, flow):
            if flow.isasync:
                run_coro_as_sync(
                    run_flow(flow, flow_run=flow_run, error_logger=run_logger)
                )
            else:
                run_flow(flow, flow_run=flow_run, error_logger=run_logger)


__getattr__: Callable[[str], Any] = getattr_migration(__name__)
