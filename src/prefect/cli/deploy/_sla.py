from __future__ import annotations

import json
from typing import Any, List, Union
from uuid import UUID

from pydantic import TypeAdapter

from prefect._experimental.sla.objects import SlaTypes
from prefect.client.base import ServerType
from prefect.client.orchestration import PrefectClient

SlaAdapter: TypeAdapter[SlaTypes] = TypeAdapter(SlaTypes)


def _gather_deployment_sla_definitions(
    sla_flags: Union[list[str], None], existing_slas: Union[list[dict[str, Any]], None]
) -> Union[list[dict[str, Any]], None]:
    pass


def _initialize_deployment_slas(
    deployment_id: UUID, sla_specs: list[dict[str, Any]]
) -> list[SlaTypes]:
    pass


async def _create_slas(
    client: PrefectClient,
    deployment_id: UUID,
    slas: List[SlaTypes],
):
    pass
