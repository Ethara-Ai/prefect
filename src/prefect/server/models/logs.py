"""
Functions for interacting with log ORM objects.
Intended for internal use by the Prefect REST API.
"""

from typing import TYPE_CHECKING, Generator, Optional, Sequence, Tuple

from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession

import prefect.server.schemas as schemas
from prefect.logging import get_logger
from prefect.server.database import PrefectDBInterface, db_injector, orm_models
from prefect.server.logs import messaging
from prefect.server.schemas.actions import LogCreate
from prefect.utilities.collections import batched_iterable

# We have a limit of 32,767 parameters at a time for a single query...
MAXIMUM_QUERY_PARAMETERS = 32_767

# ...and logs have a certain number of fields...
NUMBER_OF_LOG_FIELDS = len(schemas.core.Log.model_fields)

# ...so we can only INSERT batches of a certain size at a time
LOG_BATCH_SIZE = MAXIMUM_QUERY_PARAMETERS // NUMBER_OF_LOG_FIELDS

if TYPE_CHECKING:
    import logging

logger: "logging.Logger" = get_logger(__name__)


def split_logs_into_batches(
    logs: Sequence[schemas.actions.LogCreate],
) -> Generator[Tuple[LogCreate, ...], None, None]:
    pass


def _sanitize_log_strings(log: LogCreate) -> LogCreate:
    """Strip null bytes from log string fields.

    PostgreSQL rejects strings containing null bytes (0x00) with
    ``CharacterNotInRepertoireError``.  Rather than letting the INSERT
    fail, we replace them here so the rest of the log record is preserved.
    """
    pass


@db_injector
async def create_logs(
    db: PrefectDBInterface, session: AsyncSession, logs: Sequence[LogCreate]
) -> None:
    """
    Creates new logs

    Args:
        session: a database session
        logs: a list of log schemas

    Returns:
        None
    """
    pass


@db_injector
async def read_logs(
    db: PrefectDBInterface,
    session: AsyncSession,
    log_filter: Optional[schemas.filters.LogFilter],
    offset: Optional[int] = None,
    limit: Optional[int] = None,
    sort: schemas.sorting.LogSort = schemas.sorting.LogSort.TIMESTAMP_ASC,
) -> Sequence[orm_models.Log]:
    """
    Read logs.

    Args:
        session: a database session
        db: the database interface
        log_filter: only select logs that match these filters
        offset: Query offset
        limit: Query limit
        sort: Query sort

    Returns:
        List[orm_models.Log]: the matching logs
    """
    pass


@db_injector
async def delete_logs(
    db: PrefectDBInterface,
    session: AsyncSession,
    log_filter: schemas.filters.LogFilter,
) -> int:
    pass
