"""
SDK data fetcher module.

This module is responsible for fetching deployment and work pool data from the
Prefect API and converting it to the internal data models used by the SDK generator.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any
from uuid import UUID

import prefect
from prefect._sdk.models import (
    DeploymentInfo,
    FlowInfo,
    SDKData,
    SDKGenerationMetadata,
    WorkPoolInfo,
)
from prefect.client.schemas.filters import (
    DeploymentFilter,
    DeploymentFilterName,
    FlowFilter,
    FlowFilterId,
    FlowFilterName,
)
from prefect.exceptions import ObjectNotFound
from prefect.settings.context import get_current_settings

if TYPE_CHECKING:
    from prefect.client.orchestration import PrefectClient
    from prefect.client.schemas.responses import DeploymentResponse


@dataclass
class FetchResult:
    """Result of fetching SDK data from the API.

    Attributes:
        data: The SDK data if fetching was successful.
        warnings: List of warnings encountered during fetching.
        errors: List of errors encountered during fetching (non-fatal).
    """

    data: SDKData
    warnings: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)


class SDKFetcherError(Exception):
    """Base exception for SDK fetcher errors."""

    pass


class AuthenticationError(SDKFetcherError):
    """Raised when authentication with the Prefect API fails."""

    pass


class APIConnectionError(SDKFetcherError):
    """Raised when the Prefect API cannot be reached."""

    pass


class NoDeploymentsError(SDKFetcherError):
    """Raised when no deployments are found."""

    pass


async def _check_authentication(client: "PrefectClient") -> None:
    """Check if the client is authenticated.

    Args:
        client: The Prefect client to check.

    Raises:
        AuthenticationError: If not authenticated.
        APIConnectionError: If the API cannot be reached.
    """
    pass


async def _fetch_deployments(
    client: "PrefectClient",
    flow_filter: FlowFilter | None = None,
    deployment_filter: DeploymentFilter | None = None,
) -> list["DeploymentResponse"]:
    """Fetch all deployments with pagination.

    Args:
        client: The Prefect client to use.
        flow_filter: Optional filter for flows.
        deployment_filter: Optional filter for deployments.

    Returns:
        List of deployment responses.
    """
    pass


async def _fetch_work_pool(
    client: "PrefectClient",
    work_pool_name: str,
) -> WorkPoolInfo | None:
    """Fetch a single work pool by name.

    Args:
        client: The Prefect client to use.
        work_pool_name: The name of the work pool to fetch.

    Returns:
        WorkPoolInfo if found, None if not found.

    Raises:
        Exception: For non-ObjectNotFound errors (to be caught by gather).
    """
    pass
    # Let other exceptions propagate to be captured by gather(return_exceptions=True)


async def _fetch_work_pools_parallel(
    client: "PrefectClient",
    work_pool_names: set[str],
) -> tuple[dict[str, WorkPoolInfo], list[str]]:
    """Fetch multiple work pools in parallel.

    Args:
        client: The Prefect client to use.
        work_pool_names: Set of work pool names to fetch.

    Returns:
        Tuple of (work_pools dict, warnings list).
    """
    pass


async def _fetch_flows_for_deployments(
    client: "PrefectClient",
    deployment_flow_ids: set[str],
) -> tuple[dict[str, str], list[str]]:
    """Fetch flow names for the given flow IDs.

    Args:
        client: The Prefect client to use.
        deployment_flow_ids: Set of flow IDs (as strings) to look up.

    Returns:
        Tuple of (dict mapping flow_id to flow_name, list of warnings).
    """
    pass


async def fetch_sdk_data(
    client: "PrefectClient",
    flow_names: list[str] | None = None,
    deployment_names: list[str] | None = None,
) -> FetchResult:
    """Fetch all data needed for SDK generation.

    Args:
        client: An active Prefect client.
        flow_names: Optional list of flow names to filter to.
        deployment_names: Optional list of deployment names to filter to.
            These should be in "flow-name/deployment-name" format for exact
            matching. Short names (without "/") will match any deployment
            with that name across all flows.

    Returns:
        FetchResult containing SDK data and any warnings/errors.

    Raises:
        AuthenticationError: If not authenticated.
        APIConnectionError: If the API cannot be reached.
        NoDeploymentsError: If no deployments match the filters.
    """
    pass
