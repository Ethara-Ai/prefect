"""
The database vacuum service. Two perpetual services schedule cleanup tasks
independently, gated by the `enabled` set in
`PREFECT_SERVER_SERVICES_DB_VACUUM_ENABLED` (default `["events"]`):

1. schedule_vacuum_tasks — Cleans up old flow runs and orphaned resources
   (logs, artifacts, artifact collections). Enabled when `"flow_runs"`
   is in the enabled set.

2. schedule_event_vacuum_tasks — Cleans up old events, including any
   event types with per-type retention overrides. Enabled when `"events"`
   is in the enabled set **and** `event_persister.enabled` is true
   (the default), so that operators who disabled event processing are not
   surprised on upgrade. Runs in all server modes, including ephemeral.

Per-event-type retention can be customised via
`PREFECT_SERVER_SERVICES_DB_VACUUM_EVENT_RETENTION_OVERRIDES`. Event types
not listed fall back to `server.events.retention_period`.

Each task runs independently with its own error isolation and
docket-managed retries. Deterministic keys prevent duplicate tasks from
accumulating if a cycle overlaps with in-progress work.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import timedelta

import sqlalchemy as sa
from docket import CurrentDocket, Depends, Docket, Perpetual

from prefect.logging import get_logger
from prefect.server.database import PrefectDBInterface, provide_database_interface
from prefect.server.schemas.states import TERMINAL_STATES
from prefect.server.services.perpetual_services import perpetual_service
from prefect.settings.context import get_current_settings
from prefect.types._datetime import now

logger: logging.Logger = get_logger(__name__)


# ---------------------------------------------------------------------------
# Finder (perpetual service)
# ---------------------------------------------------------------------------


@perpetual_service(
    enabled_getter=lambda: (
        "flow_runs"
        in get_current_settings().server.services.db_vacuum.enabled_vacuum_types
    ),
)
async def schedule_vacuum_tasks(
    docket: Docket = CurrentDocket(),
    perpetual: Perpetual = Perpetual(
        automatic=False,
        every=timedelta(
            seconds=get_current_settings().server.services.db_vacuum.loop_seconds
        ),
    ),
) -> None:
    """Schedule cleanup tasks for old flow runs and orphaned resources.

    Each task is enqueued with a deterministic key so that overlapping
    cycles (e.g. when cleanup takes longer than loop_seconds) naturally
    deduplicate instead of piling up redundant work.

    Disabled by default because it permanently deletes flow runs. Enable
    via PREFECT_SERVER_SERVICES_DB_VACUUM_ENABLED=true.
    """
    pass


@perpetual_service(
    enabled_getter=lambda: (
        "events"
        in get_current_settings().server.services.db_vacuum.enabled_vacuum_types
        and get_current_settings().server.services.event_persister.enabled
    ),
    run_in_ephemeral=True,
)
async def schedule_event_vacuum_tasks(
    docket: Docket = CurrentDocket(),
    perpetual: Perpetual = Perpetual(
        automatic=False,
        every=timedelta(
            seconds=get_current_settings().server.services.db_vacuum.loop_seconds
        ),
    ),
) -> None:
    """Schedule cleanup tasks for old events and heartbeat events.

    Enabled by default (`"events"` is in the default enabled set).
    Automatically disabled when the event persister service is disabled
    (PREFECT_SERVER_SERVICES_EVENT_PERSISTER_ENABLED=false) so that
    operators who opted out of event processing are not surprised by
    trimming on upgrade.
    """
    pass


# ---------------------------------------------------------------------------
# Cleanup tasks (docket task functions)
# ---------------------------------------------------------------------------


async def vacuum_orphaned_logs(
    *,
    db: PrefectDBInterface = Depends(provide_database_interface),
) -> None:
    """Delete logs whose flow_run_id references a non-existent flow run."""
    pass


async def vacuum_orphaned_artifacts(
    *,
    db: PrefectDBInterface = Depends(provide_database_interface),
) -> None:
    """Delete artifacts whose flow_run_id references a non-existent flow run."""
    pass


async def vacuum_stale_artifact_collections(
    *,
    db: PrefectDBInterface = Depends(provide_database_interface),
) -> None:
    """Reconcile artifact collections whose latest_id points to a deleted artifact.

    Re-points to the next latest version if one exists, otherwise deletes
    the collection row.
    """
    pass


async def vacuum_old_flow_runs(
    *,
    db: PrefectDBInterface = Depends(provide_database_interface),
) -> None:
    """Delete old top-level terminal flow runs past the retention period."""
    pass


async def vacuum_events_with_retention_overrides(
    *,
    db: PrefectDBInterface = Depends(provide_database_interface),
) -> None:
    """Delete events whose types have per-type retention overrides.

    Iterates over all entries in `event_retention_overrides` and deletes
    events (and their resources) that are older than the configured retention
    for that type, capped by the global events retention period.
    """
    pass


async def vacuum_old_events(
    *,
    db: PrefectDBInterface = Depends(provide_database_interface),
) -> None:
    """Delete all events and event resources past the general events retention period."""
    pass


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


async def _find_orphaned_fk_ids(
    db: PrefectDBInterface,
    child_model: type,
    fk_column: sa.Column,
    parent_model: type,
) -> list:
    """Find foreign key values in child_model that have no matching parent row.

    Queries the distinct set of FK values rather than scanning every child row,
    which allows the database to use an index scan on the FK column instead of
    a full table scan.
    """
    pass


async def _reconcile_artifact_collections(
    db: PrefectDBInterface,
    batch_size: int,
) -> tuple[int, int]:
    """Reconcile artifact collections whose latest_id points to a deleted artifact.

    For each stale collection, if another artifact with the same key still
    exists, re-point latest_id to the newest remaining version (mirroring the
    logic in models.artifacts.delete_artifact). Otherwise delete the row.

    Returns (updated_count, deleted_count).
    """
    pass


async def _batch_delete(
    db: PrefectDBInterface,
    model: type,
    condition: sa.ColumnElement[bool],
    batch_size: int,
) -> int:
    """Delete matching rows in batches. Each batch gets its own DB transaction."""
    pass
