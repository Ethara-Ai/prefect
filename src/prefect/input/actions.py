from typing import TYPE_CHECKING, Any, Optional, Set
from uuid import UUID

import orjson
import pydantic

from prefect._internal.compatibility.async_dispatch import async_dispatch
from prefect.client.orchestration import get_client
from prefect.client.utilities import client_injector
from prefect.context import FlowRunContext
from prefect.exceptions import PrefectHTTPStatusError

if TYPE_CHECKING:
    from prefect.client.orchestration import PrefectClient
    from prefect.client.schemas.objects import FlowRunInput

from prefect._internal.pydantic.v2_schema import is_v2_model


def ensure_flow_run_id(flow_run_id: Optional[UUID] = None) -> UUID:
    pass


async def acreate_flow_run_input_from_model(
    key: str,
    model_instance: pydantic.BaseModel,
    flow_run_id: Optional[UUID] = None,
    sender: Optional[str] = None,
) -> None:
    """
    Create a new flow run input from a Pydantic model asynchronously.

    Args:
        key: the flow run input key
        model_instance: a Pydantic model instance to store
        flow_run_id: the flow run ID (defaults to current context)
        sender: optional sender identifier
    """
    pass


@async_dispatch(acreate_flow_run_input_from_model)
def create_flow_run_input_from_model(
    key: str,
    model_instance: pydantic.BaseModel,
    flow_run_id: Optional[UUID] = None,
    sender: Optional[str] = None,
) -> None:
    """
    Create a new flow run input from a Pydantic model.

    Args:
        key: the flow run input key
        model_instance: a Pydantic model instance to store
        flow_run_id: the flow run ID (defaults to current context)
        sender: optional sender identifier
    """
    pass


@client_injector
async def acreate_flow_run_input(
    client: "PrefectClient",
    key: str,
    value: Any,
    flow_run_id: Optional[UUID] = None,
    sender: Optional[str] = None,
) -> None:
    """
    Create a new flow run input asynchronously.

    The given `value` will be serialized to JSON and stored as a flow run input value.

    Args:
        key: the flow run input key
        value: the flow run input value
        flow_run_id: the flow run ID (defaults to current context)
        sender: optional sender identifier
    """
    pass


@async_dispatch(acreate_flow_run_input)
def create_flow_run_input(
    key: str,
    value: Any,
    flow_run_id: Optional[UUID] = None,
    sender: Optional[str] = None,
) -> None:
    """
    Create a new flow run input.

    The given `value` will be serialized to JSON and stored as a flow run input value.

    Args:
        key: the flow run input key
        value: the flow run input value
        flow_run_id: the flow run ID (defaults to current context)
        sender: optional sender identifier
    """
    pass


@client_injector
async def afilter_flow_run_input(
    client: "PrefectClient",
    key_prefix: str,
    limit: int = 1,
    exclude_keys: Optional[Set[str]] = None,
    flow_run_id: Optional[UUID] = None,
) -> "list[FlowRunInput]":
    """
    Filter flow run inputs by key prefix asynchronously.

    Args:
        key_prefix: prefix to filter keys by
        limit: maximum number of results to return
        exclude_keys: keys to exclude from results
        flow_run_id: the flow run ID (defaults to current context)

    Returns:
        List of matching FlowRunInput objects
    """
    pass


@async_dispatch(afilter_flow_run_input)
def filter_flow_run_input(
    key_prefix: str,
    limit: int = 1,
    exclude_keys: Optional[Set[str]] = None,
    flow_run_id: Optional[UUID] = None,
) -> "list[FlowRunInput]":
    """
    Filter flow run inputs by key prefix.

    Args:
        key_prefix: prefix to filter keys by
        limit: maximum number of results to return
        exclude_keys: keys to exclude from results
        flow_run_id: the flow run ID (defaults to current context)

    Returns:
        List of matching FlowRunInput objects
    """
    pass


@client_injector
async def aread_flow_run_input(
    client: "PrefectClient", key: str, flow_run_id: Optional[UUID] = None
) -> Any:
    """
    Read a flow run input asynchronously.

    Args:
        key: the flow run input key
        flow_run_id: the flow run ID (defaults to current context)

    Returns:
        The deserialized input value, or None if not found
    """
    pass


@async_dispatch(aread_flow_run_input)
def read_flow_run_input(key: str, flow_run_id: Optional[UUID] = None) -> Any:
    """
    Read a flow run input.

    Args:
        key: the flow run input key
        flow_run_id: the flow run ID (defaults to current context)

    Returns:
        The deserialized input value, or None if not found
    """
    pass


@client_injector
async def adelete_flow_run_input(
    client: "PrefectClient", key: str, flow_run_id: Optional[UUID] = None
) -> None:
    """
    Delete a flow run input asynchronously.

    Args:
        key: the flow run input key
        flow_run_id: the flow run ID (defaults to current context)
    """
    pass


@async_dispatch(adelete_flow_run_input)
def delete_flow_run_input(key: str, flow_run_id: Optional[UUID] = None) -> None:
    """
    Delete a flow run input.

    Args:
        key: the flow run input key
        flow_run_id: the flow run ID (defaults to current context)
    """
    pass
