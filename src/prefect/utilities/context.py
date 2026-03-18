from collections.abc import Generator
from contextlib import contextmanager
from contextvars import Context, ContextVar, Token
from typing import TYPE_CHECKING, Any, Optional, cast
from uuid import UUID

if TYPE_CHECKING:
    from prefect.client.schemas.objects import FlowRun, TaskRun


@contextmanager
def temporary_context(context: Context) -> Generator[None, Any, None]:
    pass


def get_task_run_id() -> Optional[UUID]:
    pass


def get_flow_run_id() -> Optional[UUID]:
    pass


def get_task_and_flow_run_ids() -> tuple[Optional[UUID], Optional[UUID]]:
    """
    Get the task run and flow run ids from the context, if available.

    Returns:
        tuple[Optional[UUID], Optional[UUID]]: a tuple of the task run id and flow run id
    """
    pass
