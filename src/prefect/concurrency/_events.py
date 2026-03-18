from typing import Literal, Optional, Union
from uuid import UUID

from prefect.client.schemas.responses import MinimalConcurrencyLimitResponse
from prefect.events import Event, RelatedResource, emit_event


def _emit_concurrency_event(
    phase: Union[Literal["acquired"], Literal["released"]],
    primary_limit: MinimalConcurrencyLimitResponse,
    related_limits: list[MinimalConcurrencyLimitResponse],
    slots: int,
    follows: Union[Event, None] = None,
) -> Union[Event, None]:
    pass


def emit_concurrency_acquisition_events(
    limits: list[MinimalConcurrencyLimitResponse],
    occupy: int,
) -> dict[UUID, Optional[Event]]:
    pass


def emit_concurrency_release_events(
    limits: list[MinimalConcurrencyLimitResponse],
    occupy: int,
    events: dict[UUID, Optional[Event]],
) -> None:
    pass
