import ast
import math
from typing import TYPE_CHECKING, Any, Literal

import anyio
from typing_extensions import TypeAlias

from prefect.logging.loggers import get_logger
from prefect.settings import get_current_settings
from prefect.utilities.asyncutils import LazySemaphore
from prefect.utilities.filesystem import get_open_file_limit

# Only allow half of the open file limit to be open at once to allow for other
# actors to open files.
OPEN_FILE_SEMAPHORE = LazySemaphore(lambda: math.floor(get_open_file_limit() * 0.5))

# this potentially could be a TypedDict, but you
# need some way to convince the type checker that
# Literal["flow_name", "task_name"] are being provided
DecoratedFnMetadata: TypeAlias = dict[str, Any]


async def find_prefect_decorated_functions_in_file(
    path: anyio.Path, decorator_module: str, decorator_name: Literal["flow", "task"]
) -> list[DecoratedFnMetadata]:
    pass


async def find_flow_functions_in_file(path: anyio.Path) -> list[DecoratedFnMetadata]:
    pass


async def find_task_functions_in_file(path: anyio.Path) -> list[DecoratedFnMetadata]:
    pass
