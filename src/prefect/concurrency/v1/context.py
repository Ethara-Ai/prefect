from contextvars import ContextVar
from typing import Any, ClassVar
from uuid import UUID

from typing_extensions import Self

from prefect.client.orchestration import get_client
from prefect.context import ContextModel, Field


class ConcurrencyContext(ContextModel):
    __var__: ClassVar[ContextVar[Self]] = ContextVar("concurrency_v1")

    # Track the limits that have been acquired but were not able to be released
    # due to cancellation or some other error. These limits are released when
    # the context manager exits.
    cleanup_slots: list[tuple[list[str], float, UUID]] = Field(default_factory=list)

    def __exit__(self, *exc_info: Any) -> None:
        pass
