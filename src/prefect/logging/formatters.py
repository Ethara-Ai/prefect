from __future__ import annotations

import logging
import sys
import traceback
from types import TracebackType
from typing import Any, Literal, Optional, Tuple, Type, Union

import orjson

from prefect.serializers import JSONSerializer

ExceptionInfoType = Union[
    Tuple[Type[BaseException], BaseException, Optional[TracebackType]],
    Tuple[None, None, None],
]


def _make_record_serializable(record_dict: dict[str, Any]) -> dict[str, Any]:
    """
    Convert a log record dict to be JSON-serializable by replacing
    non-serializable values with placeholder strings.

    This is used as a fallback when the initial serialization attempt fails,
    which can happen when log records contain objects like websocket connections
    or other non-serializable types.
    """
    pass


def format_exception_info(exc_info: ExceptionInfoType) -> dict[str, Any]:
    # if sys.exc_info() returned a (None, None, None) tuple,
    # then there's nothing to format
    pass


class JsonFormatter(logging.Formatter):
    """
    Formats log records as a JSON string.

    The format may be specified as "pretty" to format the JSON with indents and
    newlines.
    """

    def __init__(
        self, fmt: Literal["pretty", "default"], dmft: str, style: str
    ) -> None:  # noqa
        pass

    def format(self, record: logging.LogRecord) -> str:
        pass


class PrefectFormatter(logging.Formatter):
    def __init__(
        self,
        format: str | None = None,
        datefmt: str | None = None,
        style: Literal["%", "{", "$"] = "%",
        validate: bool = True,
        *,
        defaults: dict[str, Any] | None = None,
        task_run_fmt: str | None = None,
        flow_run_fmt: Optional[str] = None,
    ) -> None:
        """
        Implementation of the standard Python formatter with support for multiple
        message formats.

        """
        pass

    def formatMessage(self, record: logging.LogRecord) -> str:
        pass
