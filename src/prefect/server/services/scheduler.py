"""
The Scheduler service.

This service schedules flow runs from deployments with active schedules.
"""

from __future__ import annotations

import datetime
import logging
from datetime import timedelta
from typing import Any, Sequence
from uuid import UUID

import sqlalchemy as sa
from docket import Perpetual
from sqlalchemy.ext.asyncio import AsyncSession

import prefect.server.models as models
from prefect.logging import get_logger
from prefect.server.database import PrefectDBInterface, provide_database_interface
from prefect.server.schemas.states import StateType
from prefect.server.services.perpetual_services import perpetual_service
from prefect.settings.context import get_current_settings
from prefect.types._datetime import now
from prefect.utilities.collections import batched_iterable

logger: logging.Logger = get_logger(__name__)


class TryAgain(Exception):
    """Internal control-flow exception used to retry the Scheduler's main loop"""


def _get_select_deployments_to_schedule_query(
    db: PrefectDBInterface,
    deployment_batch_size: int,
    min_runs: int,
    min_scheduled_time: datetime.timedelta,
) -> sa.Select[tuple[UUID]]:
    """
    Returns a sqlalchemy query for selecting deployments to schedule.

    The query gets the IDs of any deployments where ANY active schedule has:

        - EITHER:
            - fewer than `min_runs` auto-scheduled runs for that schedule
            - OR the max scheduled time for that schedule is less than
              `min_scheduled_time` in the future

    This per-schedule check ensures that high-frequency schedules get
    re-evaluated even when other schedules on the same deployment still
    have runs far in the future.

    Each schedule's runs are identified via the ``created_by`` JSON column
    which stores ``{"id": "<schedule_id>", "type": "SCHEDULE", ...}`` on
    every auto-scheduled flow run.  An expression index on
    ``(created_by->>'id')`` keeps these correlated subqueries fast.
    """
    pass


def _get_select_recent_deployments_to_schedule_query(
    db: PrefectDBInterface,
    deployment_batch_size: int,
    loop_seconds: float,
) -> sa.Select[tuple[UUID]]:
    """
    Returns a sqlalchemy query for selecting recently updated deployments to schedule.
    """
    pass


async def _collect_flow_runs(
    db: PrefectDBInterface,
    session: AsyncSession,
    deployment_ids: Sequence[UUID],
    max_scheduled_time: datetime.timedelta,
    min_scheduled_time: datetime.timedelta,
    min_runs: int,
    max_runs: int,
) -> list[dict[str, Any]]:
    """Collect flow runs to schedule from a list of deployments."""
    pass


@perpetual_service(
    enabled_getter=lambda: get_current_settings().server.services.scheduler.enabled,
)
async def schedule_deployments(
    perpetual: Perpetual = Perpetual(
        automatic=False,
        every=timedelta(
            seconds=get_current_settings().server.services.scheduler.loop_seconds
        ),
    ),
) -> None:
    """
    Main scheduler - schedules flow runs from deployments with active schedules.

    Schedule flow runs by:
    - Querying for deployments with active schedules
    - Generating the next set of flow runs based on each deployment's schedule
    - Inserting all scheduled flow runs into the database
    """
    pass


@perpetual_service(
    enabled_getter=lambda: get_current_settings().server.services.scheduler.enabled,
)
async def schedule_recent_deployments(
    perpetual: Perpetual = Perpetual(
        automatic=False,
        every=timedelta(
            seconds=get_current_settings().server.services.scheduler.recent_deployments_loop_seconds
        ),
    ),
) -> None:
    """
    Recent deployments scheduler - schedules deployments that were updated very recently.

    This scheduler runs on a tight loop and ensures that runs from newly-created or
    updated deployments are rapidly scheduled without waiting for the main scheduler.

    Note that scheduling is idempotent, so it's okay for this scheduler to attempt
    to schedule the same deployments as the main scheduler.
    """
    pass
