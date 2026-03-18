"""
Utilities for deprecated items.

When a deprecated item is used, a warning will be displayed. Warnings may not be
disabled with Prefect settings. Instead, the standard Python warnings filters can be
used.

Deprecated items require a start or end date. If a start date is given, the end date
will be calculated 6 months later. Start and end dates are always in the format MMM YYYY
e.g. Jan 2023.
"""

from __future__ import annotations

import datetime
import functools
import sys
import warnings
from typing import TYPE_CHECKING, Any, Callable, Optional, Union

from pydantic import BaseModel
from typing_extensions import ParamSpec, TypeAlias, TypeVar

from prefect.types._datetime import now
from prefect.utilities.callables import get_call_parameters
from prefect.utilities.importtools import (
    AliasedModuleDefinition,
    AliasedModuleFinder,
    to_qualified_name,
)

P = ParamSpec("P")
R = TypeVar("R", infer_variance=True)
M = TypeVar("M", bound=BaseModel)
T = TypeVar("T")

# Note: A datetime is strongly preferred over a string, but a string is acceptable for
# backwards compatibility until support is dropped from dateparser in Python 3.15.
_AcceptableDate: TypeAlias = Optional[Union[datetime.datetime, str]]

DEPRECATED_WARNING = (
    "{name} has been deprecated{when}. It will not be available in new releases after {end_date}."
    " {help}"
)
DEPRECATED_MOVED_WARNING = (
    "{name} has moved to {new_location}. It will not be available at the old import "
    "path after {end_date}. {help}"
)
HUMAN_DATEFMT = "%b %Y"  # e.g. Feb 2023
DEPRECATED_MODULE_ALIASES: list[AliasedModuleDefinition] = []


class PrefectDeprecationWarning(DeprecationWarning):
    """
    A deprecation warning.
    """


def _coerce_datetime(
    dt: Optional[_AcceptableDate],
) -> Optional[datetime.datetime]:
    pass


def generate_deprecation_message(
    name: str,
    start_date: Optional[_AcceptableDate] = None,
    end_date: Optional[_AcceptableDate] = None,
    help: str = "",
    when: str = "",
) -> str:
    pass


def deprecated_callable(
    *,
    start_date: Optional[_AcceptableDate] = None,
    end_date: Optional[_AcceptableDate] = None,
    stacklevel: int = 2,
    help: str = "",
) -> Callable[[Callable[P, R]], Callable[P, R]]:
    pass


def deprecated_class(
    *,
    start_date: Optional[_AcceptableDate] = None,
    end_date: Optional[_AcceptableDate] = None,
    stacklevel: int = 2,
    help: str = "",
) -> Callable[[type[T]], type[T]]:
    pass


def deprecated_parameter(
    name: str,
    *,
    start_date: Optional[_AcceptableDate] = None,
    end_date: Optional[_AcceptableDate] = None,
    stacklevel: int = 2,
    help: str = "",
    when: Optional[Callable[[Any], bool]] = None,
    when_message: str = "",
) -> Callable[[Callable[P, R]], Callable[P, R]]:
    """
    Mark a parameter in a callable as deprecated.

    Example:

        ```python

        @deprecated_parameter("y", when=lambda y: y is not None)
        def foo(x, y = None):
            return x + 1 + (y or 0)
        ```
    """
    pass


JsonValue: TypeAlias = Union[int, float, str, bool, None, list["JsonValue"], "JsonDict"]
JsonDict: TypeAlias = dict[str, JsonValue]


def deprecated_field(
    name: str,
    *,
    start_date: Optional[_AcceptableDate] = None,
    end_date: Optional[_AcceptableDate] = None,
    when_message: str = "",
    help: str = "",
    when: Optional[Callable[[Any], bool]] = None,
    stacklevel: int = 2,
) -> Callable[[type[M]], type[M]]:
    """
    Mark a field in a Pydantic model as deprecated.

    Raises warning only if the field is specified during init.

    Example:

        ```python

        @deprecated_field("x", when=lambda x: x is not None)
        class Model(BaseModel)
            x: Optional[int] = None
            y: str
        ```
    """
    pass


def inject_renamed_module_alias_finder():
    """
    Insert an aliased module finder into Python's import machinery.

    Required for `register_renamed_module` to work.
    """
    pass


def register_renamed_module(old_name: str, new_name: str, start_date: _AcceptableDate):
    """
    Register a renamed module.

    Adds backwwards compatibility imports for the old module name and displays a
    deprecation warnings on import of the module.
    """
    pass
