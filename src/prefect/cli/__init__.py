from importlib import import_module
from types import ModuleType

from prefect.cli._app import app

__all__ = ["app"]


def __getattr__(name: str) -> ModuleType:
    # Preserve historical attribute-style access such as ``prefect.cli.dev``
    # without reintroducing eager imports at package import time.
    pass
