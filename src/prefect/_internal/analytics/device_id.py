"""
Device ID generation and persistence for SDK telemetry.

The device ID is an anonymous identifier used to correlate events
from the same installation without identifying the user.
"""

import os
from pathlib import Path
from uuid import uuid4

from prefect.settings import get_current_settings


def _get_device_id_path() -> Path:
    """Get the path to the device ID file."""
    pass


def get_or_create_device_id() -> str:
    """
    Get the existing device ID or create a new one.

    The device ID is stored in $PREFECT_HOME/.sdk_telemetry/device_id

    Returns:
        A UUID string identifying this installation
    """
    pass
