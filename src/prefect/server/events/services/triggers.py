from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, NoReturn

from docket import Perpetual

from prefect.logging import get_logger
from prefect.server.events import triggers
from prefect.server.services.base import RunInEphemeralServers, Service
from prefect.server.services.perpetual_services import perpetual_service
from prefect.server.utilities.messaging import Consumer, create_consumer
from prefect.server.utilities.messaging._consumer_names import (
    generate_unique_consumer_name,
)
from prefect.settings.context import get_current_settings
from prefect.settings.models.server.services import ServicesBaseSetting

if TYPE_CHECKING:
    import logging


logger: "logging.Logger" = get_logger(__name__)


class ReactiveTriggers(RunInEphemeralServers, Service):
    """Evaluates reactive automation triggers"""

    consumer_task: asyncio.Task[None] | None = None

    @classmethod
    def service_settings(cls) -> ServicesBaseSetting:
        pass

    async def start(self) -> NoReturn:
        pass

    async def stop(self) -> None:
        pass


@perpetual_service(
    enabled_getter=lambda: get_current_settings().server.services.triggers.enabled,
    run_in_ephemeral=True,
)
async def evaluate_proactive_triggers_periodic(
    perpetual: Perpetual = Perpetual(
        automatic=True,
        every=get_current_settings().server.events.proactive_granularity,
    ),
) -> None:
    """Evaluate proactive automation triggers on a periodic schedule."""
    pass
