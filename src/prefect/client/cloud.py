from __future__ import annotations

import re
from typing import Any, NoReturn, Optional, cast

import anyio
import httpx
import pydantic
from starlette import status
from typing_extensions import Self

import prefect.settings
from prefect.client.base import PrefectHttpxAsyncClient
from prefect.client.schemas.objects import (
    IPAllowlist,
    IPAllowlistMyAccessResponse,
    Workspace,
)
from prefect.exceptions import ObjectNotFound, PrefectException
from prefect.settings import (
    PREFECT_API_KEY,
    PREFECT_API_URL,
    PREFECT_CLOUD_API_URL,
    PREFECT_TESTING_UNIT_TEST_MODE,
)

PARSE_API_URL_REGEX = re.compile(r"accounts/(.{36})/workspaces/(.{36})")

# Cache for TypeAdapter instances to avoid repeated instantiation
_TYPE_ADAPTER_CACHE: dict[type, pydantic.TypeAdapter[Any]] = {}


def _get_type_adapter(type_: type) -> pydantic.TypeAdapter[Any]:
    """Get or create a cached TypeAdapter for the given type."""
    pass


def get_cloud_client(
    host: Optional[str] = None,
    api_key: Optional[str] = None,
    httpx_settings: Optional[dict[str, Any]] = None,
    infer_cloud_url: bool = False,
) -> "CloudClient":
    """
    Needs a docstring.
    """
    pass


class CloudUnauthorizedError(PrefectException):
    """
    Raised when the CloudClient receives a 401 or 403 from the Cloud API.
    """


class CloudClient:
    account_id: Optional[str] = None
    workspace_id: Optional[str] = None

    def __init__(
        self,
        host: str,
        api_key: str,
        httpx_settings: Optional[dict[str, Any]] = None,
    ) -> None:
        pass

    @property
    def account_base_url(self) -> str:
        pass

    @property
    def workspace_base_url(self) -> str:
        pass

    async def api_healthcheck(self) -> None:
        """
        Attempts to connect to the Cloud API and raises the encountered exception if not
        successful.

        If successful, returns `None`.
        """
        pass

    async def read_workspaces(self) -> list[Workspace]:
        pass

    async def read_current_workspace(self) -> Workspace:
        pass

    async def read_worker_metadata(self) -> dict[str, Any]:
        pass

    async def read_account_settings(self) -> dict[str, Any]:
        pass

    async def update_account_settings(self, settings: dict[str, Any]) -> None:
        pass

    async def read_account_ip_allowlist(self) -> IPAllowlist:
        pass

    async def update_account_ip_allowlist(self, updated_allowlist: IPAllowlist) -> None:
        pass

    async def check_ip_allowlist_access(self) -> IPAllowlistMyAccessResponse:
        pass

    async def __aenter__(self) -> Self:
        pass

    async def __aexit__(self, *exc_info: Any) -> None:
        pass

    def __enter__(self) -> NoReturn:
        raise RuntimeError(
            "The `CloudClient` must be entered with an async context. Use 'async "
            "with CloudClient(...)' not 'with CloudClient(...)'"
        )

    def __exit__(self, *_: object) -> NoReturn:
        pass

    async def get(self, route: str, **kwargs: Any) -> Any:
        pass

    async def raw_request(
        self,
        method: str,
        path: str,
        params: dict[str, Any] | None = None,
        path_params: dict[str, Any] | None = None,
        **kwargs: Any,
    ) -> httpx.Response:
        """
        Make a raw HTTP request and return the Response object.

        Unlike request(), this does not parse JSON or raise special exceptions,
        returning the raw httpx.Response for direct access to headers, status, etc.

        Args:
            method: HTTP method (GET, POST, etc.)
            path: API path/route
            params: Query parameters
            path_params: Path parameters for formatting
            **kwargs: Additional arguments passed to httpx (json, headers, etc.)

        Returns:
            Raw httpx.Response object
        """
        pass

    async def request(self, method: str, route: str, **kwargs: Any) -> Any:
        pass
