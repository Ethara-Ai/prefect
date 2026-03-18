"""
The Foreman service. Monitors workers and marks stale resources as offline/not ready.
"""

from __future__ import annotations

import logging
from datetime import timedelta

import sqlalchemy as sa
from docket import Perpetual

from prefect.logging import get_logger
from prefect.server import models
from prefect.server.database import PrefectDBInterface, provide_database_interface
from prefect.server.models.deployments import mark_deployments_not_ready
from prefect.server.models.work_queues import mark_work_queues_not_ready
from prefect.server.models.workers import emit_work_pool_status_event
from prefect.server.schemas.internal import InternalWorkPoolUpdate
from prefect.server.schemas.statuses import (
    DeploymentStatus,
    WorkerStatus,
    WorkPoolStatus,
)
from prefect.server.services.perpetual_services import perpetual_service
from prefect.settings.context import get_current_settings
from prefect.types._datetime import now

logger: logging.Logger = get_logger(__name__)


@perpetual_service(
    enabled_getter=lambda: get_current_settings().server.services.foreman.enabled,
)
async def monitor_worker_health(
    perpetual: Perpetual = Perpetual(
        automatic=False,
        every=timedelta(
            seconds=get_current_settings().server.services.foreman.loop_seconds
        ),
    ),
) -> None:
    """
    Monitor workers and mark stale resources as offline/not ready.

    Iterates over workers currently marked as online. Marks workers as offline
    if they have an old last_heartbeat_time. Marks work pools as not ready
    if they do not have any online workers and are currently marked as ready.
    Marks deployments as not ready if they have a last_polled time that is
    older than the configured deployment last polled timeout.
    """
    pass


async def _mark_online_workers_without_recent_heartbeat_as_offline(
    db: PrefectDBInterface,
    inactivity_heartbeat_multiple: int,
    fallback_heartbeat_interval_seconds: int,
) -> None:
    """
    Updates the status of workers that have an old last heartbeat time to OFFLINE.

    An old heartbeat is one that is more than the worker's heartbeat interval
    multiplied by the inactivity_heartbeat_multiple seconds ago.
    """
    pass


async def _mark_work_pools_as_not_ready(db: PrefectDBInterface) -> None:
    """
    Marks work pools as not ready if they have no online workers.

    Emits an event and updates any bookkeeping fields on the work pool.
    """
    pass


async def _mark_deployments_as_not_ready(
    db: PrefectDBInterface,
    deployment_last_polled_timeout_seconds: int,
) -> None:
    """
    Marks deployments as NOT_READY based on their last_polled field.

    Emits an event and updates any bookkeeping fields on the deployment.
    """
    pass


async def _mark_work_queues_as_not_ready(
    db: PrefectDBInterface,
    work_queue_last_polled_timeout_seconds: int,
) -> None:
    """
    Marks work queues as NOT_READY based on their last_polled field.
    """
    pass
