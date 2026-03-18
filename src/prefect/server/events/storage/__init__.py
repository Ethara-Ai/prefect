from base64 import b64decode, b64encode
import json
from typing import TYPE_CHECKING, List, Optional, Tuple
from prefect.server.events.counting import TimeUnit
from prefect.server.events.schemas.events import EventCount


if TYPE_CHECKING:  # pragma: no cover
    from prefect.server.events.filters import EventFilter


INTERACTIVE_PAGE_SIZE: int = 50


class InvalidTokenError(ValueError):
    pass


def to_page_token(
    filter: "EventFilter", count: int, page_size: int, current_offset: int
) -> Optional[str]:
    pass


def from_page_token(page_token: str) -> Tuple["EventFilter", int, int, int]:
    pass


def process_time_based_counts(
    filter: "EventFilter",
    time_unit: TimeUnit,
    time_interval: float,
    counts: List[EventCount],
) -> List[EventCount]:
    """
    Common logic for processing time-based counts across different event backends.

    When doing time-based counting we want to do two things:

    1. Backfill any missing intervals with 0 counts.
    2. Update the start/end times that are emitted to match the beginning and
    end of the intervals rather than having them reflect the true max/min
    occurred time of the events themselves.
    """
    pass


class QueryRangeTooLarge(Exception):
    pass
