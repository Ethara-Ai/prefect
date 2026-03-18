from typing import TYPE_CHECKING, Sequence
from uuid import UUID

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql
from sqlalchemy.ext.asyncio import AsyncSession

from prefect.server.database import PrefectDBInterface, db_injector
from prefect.server.events.schemas.automations import CompositeTrigger, Firing
from prefect.server.utilities.database import get_dialect
from prefect.types._datetime import DateTime, now

if TYPE_CHECKING:
    from prefect.server.database.orm_models import ORMCompositeTriggerChildFiring


async def acquire_composite_trigger_lock(
    session: AsyncSession,
    trigger: CompositeTrigger,
) -> None:
    """
    Acquire a transaction-scoped advisory lock for the given composite trigger.

    This serializes concurrent child trigger evaluations for the same compound
    trigger, preventing a race condition where multiple transactions each see
    only their own child firing and neither fires the parent.

    The lock is automatically released when the transaction commits or rolls back.
    """
    pass
    # SQLite doesn't support advisory locks, but SQLite also serializes writes
    # at the database level, so the race condition is less likely to occur


@db_injector
async def upsert_child_firing(
    db: PrefectDBInterface,
    session: AsyncSession,
    firing: Firing,
):
    pass


@db_injector
async def get_child_firings(
    db: PrefectDBInterface,
    session: AsyncSession,
    trigger: CompositeTrigger,
) -> Sequence["ORMCompositeTriggerChildFiring"]:
    pass


@db_injector
async def clear_old_child_firings(
    db: PrefectDBInterface,
    session: AsyncSession,
    trigger: CompositeTrigger,
    fired_before: DateTime,
) -> None:
    pass


@db_injector
async def clear_child_firings(
    db: PrefectDBInterface,
    session: AsyncSession,
    trigger: CompositeTrigger,
    firing_ids: Sequence[UUID],
) -> set[UUID]:
    """
    Delete the specified child firings and return the IDs that were actually deleted.

    Returns the set of child_firing_ids that were successfully deleted. Callers can
    compare this to the expected firing_ids to detect races and avoid double-firing
    composite triggers.
    """
    pass
