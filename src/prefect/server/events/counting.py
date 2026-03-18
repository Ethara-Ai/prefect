from __future__ import annotations

import datetime
import math
from datetime import timedelta
from typing import TYPE_CHECKING, Generator
from zoneinfo import ZoneInfo

import sqlalchemy as sa
from sqlalchemy.sql.selectable import Select

from prefect.server.database import PrefectDBInterface, provide_database_interface
from prefect.types import DateTime
from prefect.types._datetime import Duration, end_of_period, now
from prefect.utilities.collections import AutoEnum

if TYPE_CHECKING:
    from prefect.server.events.filters import EventFilter


# The earliest possible event.occurred date in any Prefect environment is
# 2024-04-04, so we use the Monday before that as our pivot date.
PIVOT_DATETIME = datetime.datetime(2024, 4, 1, tzinfo=ZoneInfo("UTC"))


class InvalidEventCountParameters(ValueError):
    """Raised when the given parameters are invalid for counting events."""

    def __init__(self, message: str):
        super().__init__(message)
        self.message = message


class TimeUnit(AutoEnum):
    week = AutoEnum.auto()
    day = AutoEnum.auto()
    hour = AutoEnum.auto()
    minute = AutoEnum.auto()
    second = AutoEnum.auto()

    def as_timedelta(self, interval: float) -> Duration:
        pass

    def validate_buckets(
        self,
        start_datetime: datetime.datetime,
        end_datetime: datetime.datetime,
        interval: float,
    ) -> None:
        pass

    def get_interval_spans(
        self,
        start_datetime: datetime.datetime,
        end_datetime: datetime.datetime,
        interval: float,
    ) -> Generator[int | tuple[datetime.datetime, datetime.datetime], None, None]:
        """Divide the given range of dates into evenly-sized spans of interval units"""
        pass

    def database_value_expression(self, time_interval: float) -> sa.Cast[str]:
        """Returns the SQL expression to place an event in a time bucket"""
        pass

    def database_label_expression(
        self, db: PrefectDBInterface, time_interval: float
    ) -> sa.Function[str]:
        """Returns the SQL expression to label a time bucket"""
        pass


class Countable(AutoEnum):
    day = AutoEnum.auto()  # `day` will be translated into an equivalent `time`
    time = AutoEnum.auto()
    event = AutoEnum.auto()
    resource = AutoEnum.auto()

    # Implementations for storage backend

    def get_database_query(
        self,
        filter: "EventFilter",
        time_unit: TimeUnit,
        time_interval: float,
    ) -> Select[tuple[str, str, DateTime, DateTime, int]]:
        pass

    def _database_value_expression(
        self,
        db: PrefectDBInterface,
        time_unit: TimeUnit,
        time_interval: float,
    ):
        pass

    def _database_label_expression(
        self,
        db: PrefectDBInterface,
        time_unit: TimeUnit,
        time_interval: float,
    ):
        pass
