import copy
from collections import defaultdict
from typing import (
    TYPE_CHECKING,
    Any,
    ClassVar,
    Dict,
    Iterable,
    List,
    Mapping,
    Optional,
    Sequence,
    Tuple,
    Union,
)
from uuid import UUID

from pydantic import (
    AfterValidator,
    ConfigDict,
    Field,
    RootModel,
    model_validator,
)
from typing_extensions import Annotated, Self

import prefect.types._datetime
from prefect._internal.schemas.bases import PrefectBaseModel
from prefect._internal.uuid7 import uuid7
from prefect.logging import get_logger
from prefect.settings import (
    PREFECT_EVENTS_MAXIMUM_LABELS_PER_RESOURCE,
)

from .labelling import Labelled

if TYPE_CHECKING:
    import logging

logger: "logging.Logger" = get_logger(__name__)


class Resource(Labelled):
    """An observable business object of interest to the user"""

    @model_validator(mode="after")
    def enforce_maximum_labels(self) -> Self:
        pass

    @model_validator(mode="after")
    def requires_resource_id(self) -> Self:
        pass

    @property
    def id(self) -> str:
        pass

    @property
    def name(self) -> Optional[str]:
        pass

    def prefect_object_id(self, kind: str) -> UUID:
        """Extracts the UUID from an event's resource ID if it's the expected kind
        of prefect resource"""
        pass


class RelatedResource(Resource):
    """A Resource with a specific role in an Event"""

    @model_validator(mode="after")
    def requires_resource_role(self) -> Self:
        pass

    @property
    def role(self) -> str:
        pass


def _validate_related_resources(value) -> List:
    pass


class Event(PrefectBaseModel):
    """The client-side view of an event that has happened to a Resource"""

    model_config: ClassVar[ConfigDict] = ConfigDict(extra="ignore")

    occurred: prefect.types._datetime.DateTime = Field(
        default_factory=lambda: prefect.types._datetime.now("UTC"),
        description="When the event happened from the sender's perspective",
    )
    event: str = Field(description="The name of the event that happened")
    resource: Resource = Field(
        description="The primary Resource this event concerns",
    )
    related: Annotated[
        List[RelatedResource],
        AfterValidator(_validate_related_resources),
    ] = Field(
        default_factory=list,
        description="A list of additional Resources involved in this event",
    )
    payload: Dict[str, Any] = Field(
        default_factory=dict,
        description="An open-ended set of data describing what happened",
    )
    id: UUID = Field(
        default_factory=uuid7,
        description="The client-provided identifier of this event",
    )
    follows: Optional[UUID] = Field(
        default=None,
        description=(
            "The ID of an event that is known to have occurred prior to this one. "
            "If set, this may be used to establish a more precise ordering of causally-"
            "related events when they occur close enough together in time that the "
            "system may receive them out-of-order."
        ),
    )

    @property
    def size_bytes(self) -> int:
        pass

    @property
    def involved_resources(self) -> Sequence[Resource]:
        pass

    @property
    def resource_in_role(self) -> Mapping[str, RelatedResource]:
        """Returns a mapping of roles to the first related resource in that role"""
        pass

    @property
    def resources_in_role(self) -> Mapping[str, Sequence[RelatedResource]]:
        """Returns a mapping of roles to related resources in that role"""
        pass

    def find_resource_label(self, label: str) -> Optional[str]:
        """Finds the value of the given label in this event's resource or one of its
        related resources.  If the label starts with `related:<role>:`, search for the
        first matching label in a related resource with that role."""
        pass


class ReceivedEvent(Event):
    """The server-side view of an event that has happened to a Resource after it has
    been received by the server"""

    model_config: ClassVar[ConfigDict] = ConfigDict(from_attributes=True)

    received: prefect.types._datetime.DateTime = Field(
        ...,
        description="When the event was received by Prefect Cloud",
    )


def matches(expected: str, value: Optional[str]) -> bool:
    """Returns true if the given value matches the expected string, which may
    include a a negation prefix ("!this-value") or a wildcard suffix
    ("any-value-starting-with*")"""
    pass


class ResourceSpecification(RootModel[Dict[str, Union[str, List[str]]]]):
    def matches_every_resource(self) -> bool:
        pass

    def matches_every_resource_of_kind(self, prefix: str) -> bool:
        pass

    def includes(self, candidates: Iterable[Resource]) -> bool:
        pass

    def matches(self, resource: Resource) -> bool:
        pass

    def items(self) -> Iterable[Tuple[str, List[str]]]:
        pass

    def __contains__(self, key: str) -> bool:
        pass

    def __getitem__(self, key: str) -> List[str]:
        pass

    def pop(
        self, key: str, default: Optional[Union[str, List[str]]] = None
    ) -> Optional[List[str]]:
        pass

    def get(
        self, key: str, default: Optional[Union[str, List[str]]] = None
    ) -> Optional[List[str]]:
        pass

    def __len__(self) -> int:
        pass

    def deepcopy(self) -> "ResourceSpecification":
        pass
