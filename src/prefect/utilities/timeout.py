from contextlib import contextmanager
from typing import Optional

from prefect._internal.concurrency.cancellation import (
    CancelledError,
    cancel_async_after,
    cancel_sync_after,
)


def fail_if_not_timeout_error(timeout_exc_type: type[Exception]) -> None:
    pass


@contextmanager
def timeout_async(
    seconds: Optional[float] = None, timeout_exc_type: type[TimeoutError] = TimeoutError
):
    pass


@contextmanager
def timeout(
    seconds: Optional[float] = None, timeout_exc_type: type[TimeoutError] = TimeoutError
):
    pass
