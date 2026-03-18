from typing import Literal, Optional, Union
from uuid import UUID

from prefect.client.schemas.responses import MinimalConcurrencyLimitResponse
from prefect.events import Event, RelatedResource, emit_event


def emit_concurrency_event(
    phase: Union[Literal["acquired"], Literal["released"]],
    primary_limit: MinimalConcurrencyLimitResponse,
    related_limits: list[MinimalConcurrencyLimitResponse],
    task_run_id: UUID,
    follows: Union[Event, None] = None,
) -> Union[Event, None]:
    pass


def emit_concurrency_acquisition_events(
    limits: list[MinimalConcurrencyLimitResponse],
    task_run_id: UUID,
) -> dict[UUID, Optional[Event]]:
    pass


def emit_concurrency_release_events(
    limits: list[MinimalConcurrencyLimitResponse],
    events: dict[UUID, Optional[Event]],
    task_run_id: UUID,
) -> None:
    pass
