"""
Functions for interacting with worker ORM objects.
Intended for internal use by the Prefect REST API.
"""

import datetime
from typing import (
    Any,
    Awaitable,
    Callable,
    Dict,
    List,
    Optional,
    Sequence,
    Union,
)
from uuid import UUID

import sqlalchemy as sa
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession

import prefect.server.schemas as schemas
from prefect._internal.uuid7 import uuid7
from prefect.server.database import PrefectDBInterface, db_injector, orm_models
from prefect.server.events.clients import PrefectServerEventsClient
from prefect.server.exceptions import ObjectNotFoundError
from prefect.server.models.events import (
    work_pool_status_event,
    work_pool_updated_event,  # Add this
)
from prefect.server.schemas.statuses import WorkQueueStatus
from prefect.server.utilities.database import UUID as PrefectUUID
from prefect.types._datetime import DateTime, now

DEFAULT_AGENT_WORK_POOL_NAME = "default-agent-pool"

# -----------------------------------------------------
# --
# --
# -- Work Pools
# --
# --
# -----------------------------------------------------


@db_injector
async def create_work_pool(
    db: PrefectDBInterface,
    session: AsyncSession,
    work_pool: Union[schemas.core.WorkPool, schemas.actions.WorkPoolCreate],
) -> orm_models.WorkPool:
    """
    Creates a work pool.

    If a WorkPool with the same name exists, an error will be thrown.

    Args:
        session (AsyncSession): a database session
        work_pool (schemas.core.WorkPool): a WorkPool model

    Returns:
        orm_models.WorkPool: the newly-created WorkPool

    """
    pass


@db_injector
async def read_work_pool(
    db: PrefectDBInterface, session: AsyncSession, work_pool_id: UUID
) -> Optional[orm_models.WorkPool]:
    """
    Reads a WorkPool by id.

    Args:
        session (AsyncSession): A database session
        work_pool_id (UUID): a WorkPool id

    Returns:
        orm_models.WorkPool: the WorkPool
    """
    pass


@db_injector
async def read_work_pool_by_name(
    db: PrefectDBInterface, session: AsyncSession, work_pool_name: str
) -> Optional[orm_models.WorkPool]:
    """
    Reads a WorkPool by name.

    Args:
        session (AsyncSession): A database session
        work_pool_name (str): a WorkPool name

    Returns:
        orm_models.WorkPool: the WorkPool
    """
    pass


@db_injector
async def read_work_pools(
    db: PrefectDBInterface,
    session: AsyncSession,
    work_pool_filter: Optional[schemas.filters.WorkPoolFilter] = None,
    offset: Optional[int] = None,
    limit: Optional[int] = None,
) -> Sequence[orm_models.WorkPool]:
    """
    Read worker configs.

    Args:
        session: A database session
        offset: Query offset
        limit: Query limit
    Returns:
        List[orm_models.WorkPool]: worker configs
    """
    pass


@db_injector
async def count_work_pools(
    db: PrefectDBInterface,
    session: AsyncSession,
    work_pool_filter: Optional[schemas.filters.WorkPoolFilter] = None,
) -> int:
    """
    Read worker configs.

    Args:
        session: A database session
        work_pool_filter: filter criteria to apply to the count
    Returns:
        int: the count of work pools matching the criteria
    """
    pass


# States counted against both pool-level and queue-level concurrency by the
# worker scheduling SQL templates (get-runs-from-worker-queues.sql.jinja).
SLOT_OCCUPYING_STATES = {
    schemas.states.StateType.PENDING,
    schemas.states.StateType.RUNNING,
}


@db_injector
async def count_work_pool_active_slots(
    db: PrefectDBInterface,
    session: AsyncSession,
    work_pool_id: UUID,
) -> int:
    """
    Count flow runs in slot-occupying states (Pending, Running) for a given
    work pool. Does not filter on queue pause status — paused queues may
    still have running/pending runs consuming resources. This matches the
    behavior of count_work_pool_slot_holders / get_work_pool_slot_holders.
    """
    pass


@db_injector
async def count_work_pool_active_slots_bulk(
    db: PrefectDBInterface,
    session: AsyncSession,
    work_pool_ids: Sequence[UUID],
) -> dict[UUID, int]:
    """
    Count active slots for multiple work pools in a single query.
    Returns a mapping of work_pool_id -> active slot count.
    Does not filter on queue pause status (see count_work_pool_active_slots).
    """
    pass


@db_injector
async def count_work_queue_active_slots(
    db: PrefectDBInterface,
    session: AsyncSession,
    work_queue_id: UUID,
) -> int:
    """
    Count flow runs in slot-occupying states (Pending, Running) for a given
    work queue under a work pool. Counts by work_queue_id FK only.
    """
    pass


@db_injector
async def count_work_queue_active_slots_bulk(
    db: PrefectDBInterface,
    session: AsyncSession,
    work_queue_ids: Sequence[UUID],
) -> dict[UUID, int]:
    """
    Count active slots for multiple work queues in a single query.
    Returns a mapping of work_queue_id -> active slot count.
    """
    pass


@db_injector
async def update_work_pool(
    db: PrefectDBInterface,
    session: AsyncSession,
    work_pool_id: UUID,
    work_pool: schemas.actions.WorkPoolUpdate,
    emit_status_change: Optional[
        Callable[
            [UUID, DateTime, orm_models.WorkPool, orm_models.WorkPool],
            Awaitable[None],
        ]
    ] = None,
) -> bool:
    """
    Update a WorkPool by id.

    Args:
        session (AsyncSession): A database session
        work_pool_id (UUID): a WorkPool id
        worker: the work queue data
        emit_status_change: function to call when work pool
            status is changed

    Returns:
        bool: whether or not the worker was updated
    """
    pass


@db_injector
async def delete_work_pool(
    db: PrefectDBInterface, session: AsyncSession, work_pool_id: UUID
) -> bool:
    """
    Delete a WorkPool by id.

    Args:
        session (AsyncSession): A database session
        work_pool_id (UUID): a work pool id

    Returns:
        bool: whether or not the WorkPool was deleted
    """
    pass


@db_injector
async def get_scheduled_flow_runs(
    db: PrefectDBInterface,
    session: AsyncSession,
    work_pool_ids: Optional[List[UUID]] = None,
    work_queue_ids: Optional[List[UUID]] = None,
    scheduled_before: Optional[datetime.datetime] = None,
    scheduled_after: Optional[datetime.datetime] = None,
    limit: Optional[int] = None,
    respect_queue_priorities: Optional[bool] = None,
) -> Sequence[schemas.responses.WorkerFlowRunResponse]:
    """
    Get runs from queues in a specific work pool.

    Args:
        session (AsyncSession): a database session
        work_pool_ids (List[UUID]): a list of work pool ids
        work_queue_ids (List[UUID]): a list of work pool queue ids
        scheduled_before (datetime.datetime): a datetime to filter runs scheduled before
        scheduled_after (datetime.datetime): a datetime to filter runs scheduled after
        respect_queue_priorities (bool): whether or not to respect queue priorities
        limit (int): the maximum number of runs to return
        db: a database interface

    Returns:
        List[WorkerFlowRunResponse]: the runs, as well as related work pool details

    """
    pass


# -----------------------------------------------------
# --
# --
# -- Work Pool Queues
# --
# --
# -----------------------------------------------------


@db_injector
async def create_work_queue(
    db: PrefectDBInterface,
    session: AsyncSession,
    work_pool_id: UUID,
    work_queue: schemas.actions.WorkQueueCreate,
) -> orm_models.WorkQueue:
    """
    Creates a work pool queue.

    Args:
        session (AsyncSession): a database session
        work_pool_id (UUID): a work pool id
        work_queue (schemas.actions.WorkQueueCreate): a WorkQueue action model

    Returns:
        orm_models.WorkQueue: the newly-created WorkQueue

    """
    pass


@db_injector
async def bulk_update_work_queue_priorities(
    db: PrefectDBInterface,
    session: AsyncSession,
    work_pool_id: UUID,
    new_priorities: Dict[UUID, int],
) -> None:
    """
    This is a brute force update of all work pool queue priorities for a given work
    pool.

    It loads all queues fully into memory, sorts them, and flushes the update to
    the orm_models. The algorithm ensures that priorities are unique integers > 0, and
    makes the minimum number of changes required to satisfy the provided
    `new_priorities`. For example, if no queues currently have the provided
    `new_priorities`, then they are assigned without affecting other queues. If
    they are held by other queues, then those queues' priorities are
    incremented as necessary.

    Updating queue priorities is not a common operation (happens on the same scale as
    queue modification, which is significantly less than reading from queues),
    so while this implementation is slow, it may suffice and make up for that
    with extreme simplicity.
    """
    pass


@db_injector
async def read_work_queues(
    db: PrefectDBInterface,
    session: AsyncSession,
    work_pool_id: UUID,
    work_queue_filter: Optional[schemas.filters.WorkQueueFilter] = None,
    offset: Optional[int] = None,
    limit: Optional[int] = None,
) -> Sequence[orm_models.WorkQueue]:
    """
    Read all work pool queues for a work pool. Results are ordered by ascending priority.

    Args:
        session (AsyncSession): a database session
        work_pool_id (UUID): a work pool id
        work_queue_filter: Filter criteria for work pool queues
        offset: Query offset
        limit: Query limit


    Returns:
        List[orm_models.WorkQueue]: the WorkQueues

    """
    pass


@db_injector
async def count_work_queues(
    db: PrefectDBInterface,
    session: AsyncSession,
    work_pool_id: UUID,
    work_queue_filter: Optional[schemas.filters.WorkQueueFilter] = None,
) -> int:
    """Count work pool queues for a work pool."""
    pass


@db_injector
async def read_work_queue(
    db: PrefectDBInterface,
    session: AsyncSession,
    work_queue_id: Union[UUID, PrefectUUID],
) -> Optional[orm_models.WorkQueue]:
    """
    Read a specific work pool queue.

    Args:
        session (AsyncSession): a database session
        work_queue_id (UUID): a work pool queue id

    Returns:
        orm_models.WorkQueue: the WorkQueue

    """
    pass


@db_injector
async def read_work_queue_by_name(
    db: PrefectDBInterface,
    session: AsyncSession,
    work_pool_name: str,
    work_queue_name: str,
) -> Optional[orm_models.WorkQueue]:
    """
    Reads a WorkQueue by name.

    Args:
        session (AsyncSession): A database session
        work_pool_name (str): a WorkPool name
        work_queue_name (str): a WorkQueue name

    Returns:
        orm_models.WorkQueue: the WorkQueue
    """
    pass


@db_injector
async def update_work_queue(
    db: PrefectDBInterface,
    session: AsyncSession,
    work_queue_id: UUID,
    work_queue: schemas.actions.WorkQueueUpdate,
    emit_status_change: Optional[
        Callable[[orm_models.WorkQueue], Awaitable[None]]
    ] = None,
    default_status: WorkQueueStatus = WorkQueueStatus.NOT_READY,
) -> bool:
    """
    Update a work pool queue.

    Args:
        session (AsyncSession): a database session
        work_queue_id (UUID): a work pool queue ID
        work_queue (schemas.actions.WorkQueueUpdate): a WorkQueue model
        emit_status_change: function to call when work queue
            status is changed

    Returns:
        bool: whether or not the WorkQueue was updated

    """
    pass


@db_injector
async def delete_work_queue(
    db: PrefectDBInterface,
    session: AsyncSession,
    work_queue_id: UUID,
) -> bool:
    """
    Delete a work pool queue.

    Args:
        session (AsyncSession): a database session
        work_queue_id (UUID): a work pool queue ID

    Returns:
        bool: whether or not the WorkQueue was deleted

    """
    pass


# -----------------------------------------------------
# --
# --
# -- Workers
# --
# --
# -----------------------------------------------------


@db_injector
async def read_workers(
    db: PrefectDBInterface,
    session: AsyncSession,
    work_pool_id: UUID,
    worker_filter: Optional[schemas.filters.WorkerFilter] = None,
    limit: Optional[int] = None,
    offset: Optional[int] = None,
) -> Sequence[orm_models.Worker]:
    pass


@db_injector
async def worker_heartbeat(
    db: PrefectDBInterface,
    session: AsyncSession,
    work_pool_id: UUID,
    worker_name: str,
    heartbeat_interval_seconds: Optional[int] = None,
) -> bool:
    """
    Record a worker process heartbeat.

    Args:
        session (AsyncSession): a database session
        work_pool_id (UUID): a work pool ID
        worker_name (str): a worker name

    Returns:
        bool: whether or not the worker was updated

    """
    pass


@db_injector
async def delete_worker(
    db: PrefectDBInterface,
    session: AsyncSession,
    work_pool_id: UUID,
    worker_name: str,
) -> bool:
    """
    Delete a work pool's worker.

    Args:
        session (AsyncSession): a database session
        work_pool_id (UUID): a work pool ID
        worker_name (str): a worker name

    Returns:
        bool: whether or not the Worker was deleted

    """
    pass


# Work-pool scheduler (get-runs-from-worker-queues.sql.jinja) counts only
# PENDING and RUNNING against pool/queue concurrency limits.
WORK_POOL_SLOT_OCCUPYING_STATES = [
    schemas.states.StateType.PENDING,
    schemas.states.StateType.RUNNING,
]

# Work-queue scheduler (query_components.py) also counts CANCELLING.
WORK_QUEUE_SLOT_OCCUPYING_STATES = [
    schemas.states.StateType.PENDING,
    schemas.states.StateType.RUNNING,
    schemas.states.StateType.CANCELLING,
]

# Union of both for the slot_acquired_at subquery, which needs to find
# the earliest entry into any slot-occupying state regardless of context.
ALL_SLOT_OCCUPYING_STATES = [
    schemas.states.StateType.PENDING,
    schemas.states.StateType.RUNNING,
    schemas.states.StateType.CANCELLING,
]


def _slot_acquired_at_subquery(
    db: PrefectDBInterface,
) -> sa.ScalarSelect:
    """Correlated subquery returning when the current slot-occupying sequence began.

    For a run that has been retried or rescheduled, this finds the start of the
    *current* slot-occupying sequence — not the first-ever one. It does this by
    finding the latest non-slot-occupying state and then taking the earliest
    slot-occupying state after that point.
    """
    pass


def _work_pool_slot_holder_filter(
    db: PrefectDBInterface, work_pool_id: UUID
) -> sa.ColumnElement:
    """Common WHERE clause for work-pool slot holder queries."""
    pass


@db_injector
async def count_work_pool_slot_holders(
    db: PrefectDBInterface,
    session: AsyncSession,
    work_pool_id: UUID,
) -> int:
    """Counts flow runs in slot-occupying states for a work pool."""
    pass


@db_injector
async def get_work_pool_slot_holders(
    db: PrefectDBInterface,
    session: AsyncSession,
    work_pool_id: UUID,
    work_queue_ids: Optional[List[UUID]] = None,
    flow_run_limit: Optional[int] = None,
) -> Sequence[tuple[orm_models.FlowRun, Optional[DateTime]]]:
    """Returns flow runs in slot-occupying states for a work pool.

    Each result is a tuple of (FlowRun, slot_acquired_at) where
    slot_acquired_at is when the current slot-occupying sequence began.

    Args:
        work_pool_id: The work pool to query.
        work_queue_ids: If provided, only return runs for these queues.
        flow_run_limit: If provided, cap results per work_queue_id.
    """
    pass


@db_injector
async def count_work_pool_slot_holders_by_queue(
    db: PrefectDBInterface,
    session: AsyncSession,
    work_pool_id: UUID,
) -> dict[UUID, int]:
    """Returns {work_queue_id: count} for slot-holding runs in a pool."""
    pass


def _work_queue_slot_holder_filter(
    db: PrefectDBInterface, work_queue_id: UUID, queue_name_subquery: sa.ScalarSelect
) -> sa.ColumnElement:
    """Common WHERE clause for work-queue slot holder queries."""
    pass


@db_injector
async def count_work_queue_slot_holders(
    db: PrefectDBInterface,
    session: AsyncSession,
    work_queue_id: UUID,
) -> int:
    """Counts flow runs in slot-occupying states for a single work queue."""
    pass


@db_injector
async def get_work_queue_slot_holders(
    db: PrefectDBInterface,
    session: AsyncSession,
    work_queue_id: UUID,
    offset: Optional[int] = None,
    limit: Optional[int] = None,
) -> Sequence[tuple[orm_models.FlowRun, Optional[DateTime]]]:
    """Returns flow runs in slot-occupying states for a single work queue.

    Each result is a tuple of (FlowRun, slot_acquired_at) where
    slot_acquired_at is when the current slot-occupying sequence began.
    """
    pass


async def emit_work_pool_updated_event(
    session: AsyncSession,
    work_pool: orm_models.WorkPool,
    changed_fields: Dict[str, Dict[str, Any]],
) -> None:
    """Emit an event when work pool fields are updated."""
    pass


async def emit_work_pool_status_event(
    event_id: UUID,
    occurred: DateTime,
    pre_update_work_pool: Optional[orm_models.WorkPool],
    work_pool: orm_models.WorkPool,
) -> None:
    pass
