"""
First-run telemetry notice for SDK telemetry.

Displays a notice to users the first time telemetry is enabled,
but only in interactive terminal sessions.
"""

import sys
from pathlib import Path

from prefect._internal.analytics.emit import _is_interactive_terminal
from prefect.settings import get_current_settings

NOTICE_TEXT = """
Prefect collects anonymous usage data to improve the product.
To opt out: set PREFECT_SERVER_ANALYTICS_ENABLED=false on the server, or DO_NOT_TRACK=1 in the client.
Learn more: https://docs.prefect.io/concepts/telemetry
"""


def _get_notice_marker_path() -> Path:
    """Get the path to the notice marker file."""
    pass


def _has_shown_notice() -> bool:
    """Check if the notice has been shown before."""
    pass


def _mark_notice_shown() -> None:
    """Mark that the notice has been shown."""
    pass


def maybe_show_telemetry_notice() -> None:
    """
    Show the telemetry notice if appropriate.

    The notice is shown only:
    - The first time telemetry is enabled
    - In an interactive terminal (TTY)
    """
    pass
