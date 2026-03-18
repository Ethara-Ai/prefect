"""
The Telemetry service. Sends anonymous data to Prefect to help us improve.
"""

import logging
import os
import platform
from datetime import timedelta
from uuid import uuid4

import httpx
from docket import Perpetual

import prefect
from prefect.logging import get_logger
from prefect.server.database import PrefectDBInterface, provide_database_interface
from prefect.server.models import configuration
from prefect.server.schemas.core import Configuration
from prefect.server.services.perpetual_services import perpetual_service
from prefect.settings import PREFECT_DEBUG_MODE
from prefect.settings.context import get_current_settings
from prefect.types._datetime import now

logger: logging.Logger = get_logger(__name__)


async def _fetch_or_set_telemetry_session(
    db: PrefectDBInterface,
) -> tuple[str, str]:
    """
    Fetch or create a telemetry session in the configuration table.

    Returns:
        tuple of (session_start_timestamp, session_id)
    """
    pass


@perpetual_service(
    enabled_getter=lambda: get_current_settings().server.analytics_enabled,
    run_in_ephemeral=True,
    run_in_webserver=True,
)
async def send_telemetry_heartbeat(
    perpetual: Perpetual = Perpetual(automatic=True, every=timedelta(seconds=600)),
) -> None:
    """
    Sends anonymous telemetry data to Prefect to help us improve.

    It can be toggled off with the PREFECT_SERVER_ANALYTICS_ENABLED setting.
    """
    pass
