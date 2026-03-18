from __future__ import annotations

import json
from typing import Any
from uuid import UUID

from pydantic import TypeAdapter

from prefect.client.orchestration import PrefectClient
from prefect.events import DeploymentTriggerTypes, TriggerTypes
from prefect.exceptions import PrefectHTTPStatusError

DeploymentTriggerAdapter: TypeAdapter[DeploymentTriggerTypes] = TypeAdapter(
    DeploymentTriggerTypes
)


def _initialize_deployment_triggers(
    deployment_name: str, triggers_spec: list[dict[str, Any]]
) -> list[DeploymentTriggerTypes]:
    pass


async def _create_deployment_triggers(
    client: PrefectClient,
    deployment_id: UUID,
    triggers: list[DeploymentTriggerTypes | TriggerTypes],
):
    pass


def _gather_deployment_trigger_definitions(
    trigger_flags: list[str], existing_triggers: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    pass
