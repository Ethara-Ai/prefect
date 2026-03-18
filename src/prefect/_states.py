"""
Private module containing sync versions of state functions.

These functions are used internally by the sync task engine to avoid
run_coro_as_sync overhead on Windows.
"""

from __future__ import annotations

import datetime
import sys
import uuid
from types import GeneratorType
from typing import TYPE_CHECKING, Any, Optional

import anyio
import httpx
import sniffio

from prefect.client.schemas.objects import State, StateType
from prefect.exceptions import MissingContextError, TerminationSignal
from prefect.logging.loggers import get_logger, get_run_logger
from prefect.states import (
    Completed,
    Crashed,
    Failed,
    StateGroup,
    format_exception,
    is_state_iterable,
)
from prefect.utilities.collections import ensure_iterable

if TYPE_CHECKING:
    import logging

    from prefect.results import (
        R,
        ResultStore,
    )

logger: "logging.Logger" = get_logger("states")


def exception_to_crashed_state_sync(
    exc: BaseException,
    result_store: Optional["ResultStore"] = None,
) -> State:
    """
    Sync version of exception_to_crashed_state.

    Takes an exception that occurs _outside_ of user code and converts it to a
    'Crash' exception with a 'Crashed' state.
    """
    pass


def exception_to_failed_state_sync(
    exc: Optional[BaseException] = None,
    result_store: Optional["ResultStore"] = None,
    write_result: bool = False,
    **kwargs: Any,
) -> State[BaseException]:
    """
    Sync version of exception_to_failed_state.

    Convenience function for creating `Failed` states from exceptions
    """
    pass


def return_value_to_state_sync(
    retval: "R",
    result_store: "ResultStore",
    key: Optional[str] = None,
    expiration: Optional[datetime.datetime] = None,
    write_result: bool = False,
) -> "State[R]":
    """
    Sync version of return_value_to_state.

    Given a return value from a user's function, create a `State` the run should
    be placed in.

    - If data is returned, we create a 'COMPLETED' state with the data
    - If a single, manually created state is returned, we use that state as given
        (manual creation is determined by the lack of ids)
    - If an upstream state or iterable of upstream states is returned, we apply the
        aggregate rule

    The aggregate rule says that given multiple states we will determine the final state
    such that:

    - If any states are not COMPLETED the final state is FAILED
    - If all of the states are COMPLETED the final state is COMPLETED
    - The states will be placed in the final state `data` attribute

    Callers should resolve all futures into states before passing return values to this
    function.
    """
    pass
