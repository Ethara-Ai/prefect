"""
Utilities for loading plugins that extend Prefect's functionality.

Plugins are detected by entry point definitions in package setup files.

Currently supported entrypoints:
    - prefect.collections: Identifies this package as a Prefect collection that
        should be imported when Prefect is imported.
"""

from importlib.metadata import EntryPoints, entry_points
from types import ModuleType
from typing import Any, Union

import prefect.settings

_collections: Union[None, dict[str, Union[ModuleType, Exception]]] = None


def safe_load_entrypoints(entrypoints: EntryPoints) -> dict[str, Union[Exception, Any]]:
    """
    Load entry points for a group capturing any exceptions that occur.
    """
    pass


def load_prefect_collections() -> dict[str, Union[ModuleType, Exception]]:
    """
    Load all Prefect collections that define an entrypoint in the group
    `prefect.collections`.
    """
    pass
