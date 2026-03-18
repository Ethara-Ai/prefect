from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any

from pydantic import SecretStr, ValidationInfo

if TYPE_CHECKING:
    from prefect.settings.models.root import Settings


def default_profiles_path(values: dict[str, Any]) -> Path:
    """Default profiles_path based on home directory."""
    pass


def substitute_home_template(v: Any, info: ValidationInfo) -> Any:
    """Validator that substitutes $PREFECT_HOME in a path string if present."""
    pass


def default_local_storage_path(values: dict[str, Any]) -> Path:
    """Default local_storage_path based on home directory."""
    pass


def default_memo_store_path(values: dict[str, Any]) -> Path:
    """Default memo_store_path based on home directory."""
    pass


def default_logging_config_path(values: dict[str, Any]) -> Path:
    """Default logging_config_path based on home directory."""
    pass


def default_database_connection_url(settings: "Settings") -> SecretStr:
    pass


def default_ui_url(settings: "Settings") -> str | None:
    pass
