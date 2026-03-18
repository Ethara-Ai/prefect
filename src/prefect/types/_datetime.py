from __future__ import annotations

import datetime
import sys
from contextlib import contextmanager
from typing import Annotated, Any, Union, cast
from unittest import mock
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError, available_timezones

import humanize
from dateutil.parser import parse
from pydantic import AfterValidator
from typing_extensions import TypeAlias

if sys.version_info >= (3, 13):
    from whenever import DateTimeDelta

    DateTime: TypeAlias = datetime.datetime
    Date: TypeAlias = datetime.date
    Duration: TypeAlias = datetime.timedelta
    Interval: TypeAlias = Union[datetime.timedelta, DateTimeDelta]
else:
    import pendulum
    import pendulum.tz
    from pydantic_extra_types.pendulum_dt import (
        Date as PydanticDate,
    )
    from pydantic_extra_types.pendulum_dt import (
        DateTime as PydanticDateTime,
    )
    from pydantic_extra_types.pendulum_dt import (
        Duration as PydanticDuration,
    )

    DateTime: TypeAlias = PydanticDateTime
    Date: TypeAlias = PydanticDate
    Duration: TypeAlias = PydanticDuration
    Interval: TypeAlias = datetime.timedelta


def parse_datetime(dt: str) -> datetime.datetime:
    pass


def get_timezones() -> tuple[str, ...]:
    pass


def create_datetime_instance(v: datetime.datetime) -> datetime.datetime:
    pass


def from_timestamp(ts: float, tz: str | Any = "UTC") -> datetime.datetime:
    pass


def human_friendly_diff(
    dt: datetime.datetime | None, other: datetime.datetime | None = None
) -> str:
    pass


def now(
    tz: str | Any = "UTC",
) -> datetime.datetime:
    pass


def end_of_period(dt: datetime.datetime, period: str) -> datetime.datetime:
    """
    Returns the end of the specified unit of time.

    Args:
        dt: The datetime to get the end of.
        period: The period to get the end of.
                Valid values: 'second', 'minute', 'hour', 'day',
                'week'

    Returns:
        DateTime: A new DateTime representing the end of the specified unit.

    Raises:
        ValueError: If an invalid unit is specified.
    """
    pass


def start_of_day(dt: datetime.datetime | DateTime) -> datetime.datetime:
    """
    Returns the start of the specified unit of time.

    Args:
        dt: The datetime to get the start of.

    Returns:
        datetime.datetime: A new datetime.datetime representing the start of the specified unit.

    Raises:
        ValueError: If an invalid unit is specified.
    """
    pass


def earliest_possible_datetime() -> datetime.datetime:
    pass


@contextmanager
def travel_to(dt: Any):
    pass


def in_local_tz(dt: datetime.datetime) -> datetime.datetime:
    pass


def to_datetime_string(dt: datetime.datetime, include_tz: bool = True) -> str:
    pass


def _validate_positive_interval(v: Interval) -> Interval:
    pass


PositiveInterval = Annotated[Interval, AfterValidator(_validate_positive_interval)]
