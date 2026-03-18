from __future__ import annotations

from typing import TYPE_CHECKING, Any, Callable

from cachetools import TTLCache

from prefect.events.related import tags_as_related_resources
from prefect.events.schemas.events import Event, RelatedResource, Resource
from prefect.logging import get_logger
from prefect.utilities.slugify import slugify

if TYPE_CHECKING:
    from prefect.client.orchestration import PrefectClient
    from prefect.client.schemas.objects import Flow as APIFlow
    from prefect.client.schemas.objects import FlowRun
    from prefect.client.schemas.responses import DeploymentResponse
    from prefect.events.clients import EventsClient


def _default_get_events_client() -> "EventsClient":
    pass


class EventEmitter:
    """Owns EventsClient lifecycle, TTL-based deployment/flow cache, and event emission.

    Lifecycle-owning service -- implements `__aenter__`/`__aexit__`.
    Dependencies injected via keyword-only constructor arguments.
    """

    def __init__(
        self,
        *,
        runner_name: str,
        client: "PrefectClient",
        get_events_client: "Callable[[], EventsClient]" = _default_get_events_client,
        cache_ttl: float = 300.0,
    ) -> None:
        self._runner_name = runner_name
        self._client = client
        self._get_events_client = get_events_client
        self._cache_ttl = cache_ttl
        self._logger = get_logger("runner.event_emitter")
        self._cache: TTLCache[str, Any] = TTLCache(maxsize=200, ttl=cache_ttl)
        self._events_client: "EventsClient | None" = None

    async def __aenter__(self) -> "EventEmitter":
        pass

    async def __aexit__(self, *exc_info: Any) -> None:
        pass

    def _event_resource(self) -> dict[str, str]:
        pass

    async def get_flow_and_deployment(
        self, flow_run: "FlowRun"
    ) -> "tuple[APIFlow | None, DeploymentResponse | None]":
        """Resolve and cache deployment + flow for a flow run.

        Uses TTLCache with composite keys. On API failure, logs WARNING and
        returns (None, None). Returns (None, None) if `flow_run` has no `deployment_id`.
        """
        pass

    async def emit_flow_run_cancelled(
        self,
        flow_run: "FlowRun",
        flow: "APIFlow | None",
        deployment: "DeploymentResponse | None",
    ) -> None:
        """Emit the cancelled-flow-run event.

        Receives (flow_run, flow, deployment) per-call to construct related resources
        and tags.
        """
        pass
