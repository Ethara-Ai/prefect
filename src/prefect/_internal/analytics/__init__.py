"""
Internal implementation for SDK Analytics.

This module contains internal functions that should not be used directly.
Use the public API from prefect.analytics instead.
"""

from prefect._internal.analytics.emit import (
    _is_interactive_terminal,
    emit_integration_event,
    emit_sdk_event,
)
from prefect._internal.analytics.enabled import is_telemetry_enabled
from prefect._internal.analytics.milestones import (
    _mark_existing_user_milestones,
    try_mark_milestone,
)
from prefect._internal.analytics.notice import maybe_show_telemetry_notice

# Track initialization state
_telemetry_initialized = False


def initialize_analytics() -> None:
    """
    Initialize SDK analytics on Prefect import.

    This function:
    1. Checks if telemetry is enabled (quick local checks only - non-blocking)
    2. Detects existing users and pre-marks their milestones (no events emitted)
    3. For new users: shows the first-run notice and emits first_sdk_import

    Onboarding events are only emitted in interactive terminals to avoid
    tracking deployed flow runs (e.g., Kubernetes jobs) as new users.

    Called automatically when Prefect is imported.
    """
    pass


__all__ = [
    "initialize_analytics",
    "is_telemetry_enabled",
    "emit_sdk_event",
    "emit_integration_event",
    "try_mark_milestone",
    "_is_interactive_terminal",
]
