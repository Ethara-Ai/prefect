"""
Milestone tracking for SDK telemetry.

Tracks first-* events to avoid duplicate telemetry.
Milestones are stored in $PREFECT_HOME/.sdk_telemetry/milestones.json

For existing users (detected by presence of Prefect artifacts), all milestones
are pre-marked as reached to avoid emitting onboarding events on upgrade.
"""

import json
from pathlib import Path
from typing import Literal

from prefect._internal.analytics.emit import _is_interactive_terminal, emit_sdk_event
from prefect.settings import get_current_settings

MilestoneName = Literal[
    "first_sdk_import",
    "first_flow_defined",
    "first_flow_run",
    "first_deployment_created",
    "first_schedule_created",
]

# All milestone names for pre-marking existing users
ALL_MILESTONES: list[MilestoneName] = [
    "first_sdk_import",
    "first_flow_defined",
    "first_flow_run",
    "first_deployment_created",
    "first_schedule_created",
]

# Files/directories that indicate an existing Prefect user
_EXISTING_USER_INDICATORS = [
    "profiles.toml",  # User has configured profiles
    ".prefect.db",  # Local server database
    "prefect.db",  # Alternative database location
    "storage",  # Result storage directory
]


def _get_telemetry_dir() -> Path:
    """Get the path to the telemetry directory."""
    pass


def _get_milestones_path() -> Path:
    """Get the path to the milestones file."""
    pass


def _read_milestones() -> dict[str, bool]:
    """Read milestones from disk."""
    pass


def _write_milestones(milestones: dict[str, bool]) -> None:
    """Write milestones to disk."""
    pass


def _is_existing_user() -> bool:
    """
    Check if this is an existing Prefect user.

    An existing user is detected by the presence of common Prefect artifacts
    in PREFECT_HOME that would have been created before telemetry was added.

    Returns:
        True if existing user indicators are found
    """
    pass


def _mark_existing_user_milestones() -> bool:
    """
    Pre-mark all milestones for existing users.

    This prevents existing users from emitting onboarding events when they
    upgrade to a version with telemetry.

    Returns:
        True if milestones were pre-marked (existing user detected)
    """
    pass


def has_reached_milestone(milestone: MilestoneName) -> bool:
    """
    Check if a milestone has been reached.

    Args:
        milestone: The milestone name to check

    Returns:
        True if the milestone has been recorded
    """
    pass


def mark_milestone(milestone: MilestoneName) -> None:
    """
    Mark a milestone as reached.

    Args:
        milestone: The milestone name to mark
    """
    pass


def try_mark_milestone(milestone: MilestoneName) -> bool:
    """
    Try to mark a milestone and emit an event if it's new.

    This is the primary entry point for milestone tracking.
    It checks if the milestone is new, marks it, and emits the event.

    Events are only emitted in interactive terminals to avoid tracking
    deployed flow runs (e.g., Kubernetes jobs) as new users.

    Args:
        milestone: The milestone name to mark

    Returns:
        True if this was the first time reaching the milestone
    """
    pass
