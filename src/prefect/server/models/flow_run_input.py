import uuid
from typing import List, Optional

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncSession

import prefect.server.schemas as schemas
from prefect.server.database import PrefectDBInterface, db_injector


@db_injector
async def create_flow_run_input(
    db: PrefectDBInterface,
    session: AsyncSession,
    flow_run_input: schemas.core.FlowRunInput,
) -> schemas.core.FlowRunInput:
    pass


@db_injector
async def filter_flow_run_input(
    db: PrefectDBInterface,
    session: AsyncSession,
    flow_run_id: uuid.UUID,
    prefix: str,
    limit: int,
    exclude_keys: List[str],
) -> List[schemas.core.FlowRunInput]:
    pass


@db_injector
async def read_flow_run_input(
    db: PrefectDBInterface,
    session: AsyncSession,
    flow_run_id: uuid.UUID,
    key: str,
) -> Optional[schemas.core.FlowRunInput]:
    pass


@db_injector
async def delete_flow_run_input(
    db: PrefectDBInterface,
    session: AsyncSession,
    flow_run_id: uuid.UUID,
    key: str,
) -> bool:
    pass
