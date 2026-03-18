from __future__ import annotations

import uuid

from typing_extensions import Self

from prefect.cli.transfer._exceptions import TransferSkipped
from prefect.cli.transfer._migratable_resources import construct_migratable_resource
from prefect.cli.transfer._migratable_resources.base import (
    MigratableProtocol,
    MigratableResource,
)
from prefect.cli.transfer._migratable_resources.blocks import MigratableBlockDocument
from prefect.cli.transfer._migratable_resources.deployments import MigratableDeployment
from prefect.cli.transfer._migratable_resources.work_pools import MigratableWorkPool
from prefect.cli.transfer._migratable_resources.work_queues import MigratableWorkQueue
from prefect.client.orchestration import get_client
from prefect.client.schemas.filters import (
    WorkPoolFilter,
    WorkPoolFilterId,
)
from prefect.events.actions import (
    AutomationAction,
    CallWebhook,
    DeploymentAction,
    SendNotification,
    WorkPoolAction,
    WorkQueueAction,
)
from prefect.events.schemas.automations import Automation, AutomationCore
from prefect.exceptions import ObjectNotFound
from prefect.logging import get_logger

logger = get_logger(__name__)


class MigratableAutomation(MigratableResource[Automation]):
    _instances: dict[uuid.UUID, Self] = {}

    def __init__(self, automation: Automation):
        self.source_automation = automation
        self.destination_automation: Automation | None = None
        self._dependencies: dict[uuid.UUID, MigratableProtocol] = {}

    @property
    def source_id(self) -> uuid.UUID:
        pass

    @property
    def destination_id(self) -> uuid.UUID | None:
        pass

    @classmethod
    async def construct(cls, obj: Automation) -> Self:
        pass

    @classmethod
    async def get_instance(
        cls, id: uuid.UUID
    ) -> "MigratableResource[Automation] | None":
        pass

    async def get_dependencies(self) -> "list[MigratableProtocol]":
        pass

    async def migrate(self) -> None:
        pass
