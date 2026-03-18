from __future__ import annotations

from typing import TYPE_CHECKING, Any, Iterable, Union

from prefect.client.orchestration.base import BaseAsyncClient, BaseClient

if TYPE_CHECKING:
    from prefect.client.schemas.actions import (
        LogCreate,
    )
    from prefect.client.schemas.filters import (
        LogFilter,
    )
    from prefect.client.schemas.objects import (
        Log,
    )
    from prefect.client.schemas.sorting import LogSort


class LogClient(BaseClient):
    def create_logs(self, logs: Iterable[Union["LogCreate", dict[str, Any]]]) -> None:
        """
        Create logs for a flow or task run
        """
        pass

    def read_logs(
        self,
        log_filter: "LogFilter | None" = None,
        limit: int | None = None,
        offset: int | None = None,
        sort: "LogSort | None" = None,
    ) -> list["Log"]:
        """
        Read flow and task run logs.
        """
        pass


class LogAsyncClient(BaseAsyncClient):
    async def create_logs(
        self, logs: Iterable[Union["LogCreate", dict[str, Any]]]
    ) -> None:
        """
        Create logs for a flow or task run

        Args:
            logs: An iterable of `LogCreate` objects or already json-compatible dicts
        """
        pass

    async def read_logs(
        self,
        log_filter: "LogFilter | None" = None,
        limit: int | None = None,
        offset: int | None = None,
        sort: "LogSort | None" = None,
    ) -> list[Log]:
        """
        Read flow and task run logs.
        """
        pass
