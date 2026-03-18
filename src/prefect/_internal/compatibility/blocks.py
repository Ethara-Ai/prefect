import inspect
from typing import Any, Union

from prefect.filesystems import NullFileSystem, WritableFileSystem


def call_explicitly_sync_block_method(
    block: Union[WritableFileSystem, NullFileSystem],
    method: str,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
) -> Any:
    """
    Call a block method synchronously.

    TODO: remove this once we have explicit sync/async methods on all storage blocks

    see https://github.com/PrefectHQ/prefect/issues/15008
    """
    pass


async def call_explicitly_async_block_method(
    block: Union[WritableFileSystem, NullFileSystem],
    method: str,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
) -> Any:
    """
    TODO: remove this once we have explicit async methods on all storage blocks

    see https://github.com/PrefectHQ/prefect/issues/15008
    """
    pass
