"""
State schemas.
"""

import warnings
from datetime import timedelta
from typing import (
    TYPE_CHECKING,
    Any,
    ClassVar,
    Literal,
    Optional,
    TypeVar,
    Union,
    overload,
)
from uuid import UUID

from pydantic import ConfigDict, Field, ValidationInfo, field_validator, model_validator
from typing_extensions import Self

from prefect._internal.uuid7 import uuid7
from prefect.client.schemas import objects
from prefect.server.utilities.schemas.bases import (
    PrefectBaseModel,
    TimeSeriesBaseModel,
)
from prefect.types._datetime import DateTime, now
from prefect.utilities.collections import AutoEnum

if TYPE_CHECKING:
    from prefect.server.database.orm_models import ORMFlowRunState, ORMTaskRunState
    from prefect.server.schemas.actions import StateCreate


R = TypeVar("R")
_State = TypeVar("_State", bound="State")


class StateType(AutoEnum):
    """Enumeration of state types."""

    SCHEDULED = AutoEnum.auto()
    PENDING = AutoEnum.auto()
    RUNNING = AutoEnum.auto()
    COMPLETED = AutoEnum.auto()
    FAILED = AutoEnum.auto()
    CANCELLED = AutoEnum.auto()
    CRASHED = AutoEnum.auto()
    PAUSED = AutoEnum.auto()
    CANCELLING = AutoEnum.auto()


class CountByState(PrefectBaseModel):
    COMPLETED: int = Field(default=0)
    PENDING: int = Field(default=0)
    RUNNING: int = Field(default=0)
    FAILED: int = Field(default=0)
    CANCELLED: int = Field(default=0)
    CRASHED: int = Field(default=0)
    PAUSED: int = Field(default=0)
    CANCELLING: int = Field(default=0)
    SCHEDULED: int = Field(default=0)

    @field_validator("*")
    @classmethod
    def check_key(cls, value: Optional[Any], info: ValidationInfo) -> Optional[Any]:
        pass


TERMINAL_STATES = {
    StateType.COMPLETED,
    StateType.CANCELLED,
    StateType.FAILED,
    StateType.CRASHED,
}


class StateDetails(PrefectBaseModel):
    flow_run_id: Optional[UUID] = None
    task_run_id: Optional[UUID] = None
    # for task runs that represent subflows, the subflow's run ID
    child_flow_run_id: Optional[UUID] = None
    scheduled_time: Optional[DateTime] = None
    cache_key: Optional[str] = None
    cache_expiration: Optional[DateTime] = None
    deferred: Optional[bool] = False
    untrackable_result: bool = False
    pause_timeout: Optional[DateTime] = None
    pause_reschedule: bool = False
    pause_key: Optional[str] = None
    run_input_keyset: Optional[dict[str, str]] = None
    refresh_cache: Optional[bool] = None
    retriable: Optional[bool] = None
    transition_id: Optional[UUID] = None
    task_parameters_id: Optional[UUID] = None
    # Captures the trace_id and span_id of the span where this state was created
    traceparent: Optional[str] = None
    # The ID of the lease that is currently holding the deployment concurrency slot
    # for this run.
    deployment_concurrency_lease_id: Optional[UUID] = None


class StateBaseModel(TimeSeriesBaseModel):
    def orm_dict(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        """
        This method is used as a convenience method for constructing fixtues by first
        building a `State` schema object and converting it into an ORM-compatible
        format. Because the `data` field is not writable on ORM states, this method
        omits the `data` field entirely for the purposes of constructing an ORM model.
        If state data is required, an artifact must be created separately.
        """
        pass


class State(StateBaseModel):
    """Represents the state of a run."""

    model_config: ClassVar[ConfigDict] = ConfigDict(from_attributes=True)

    type: StateType
    name: Optional[str] = Field(default=None)
    timestamp: DateTime = Field(default_factory=lambda: now("UTC"))
    message: Optional[str] = Field(default=None, examples=["Run started"])
    data: Optional[Any] = Field(
        default=None,
        description=(
            "Data associated with the state, e.g. a result. "
            "Content must be storable as JSON."
        ),
    )
    state_details: StateDetails = Field(default_factory=StateDetails)

    @classmethod
    def from_orm_without_result(
        cls,
        orm_state: Union["ORMFlowRunState", "ORMTaskRunState"],
        with_data: Optional[Any] = None,
    ) -> Self:
        """
        During orchestration, ORM states can be instantiated prior to inserting results
        into the artifact table and the `data` field will not be eagerly loaded. In
        these cases, sqlalchemy will attempt to lazily load the the relationship, which
        will fail when called within a synchronous pydantic method.

        This method will construct a `State` object from an ORM model without a loaded
        artifact and attach data passed using the `with_data` argument to the `data`
        field.
        """
        pass

    @model_validator(mode="after")
    def default_name_from_type(self) -> Self:
        """If a name is not provided, use the type"""
        pass

    @model_validator(mode="after")
    def default_scheduled_start_time(self) -> Self:
        pass

    def is_scheduled(self) -> bool:
        pass

    def is_pending(self) -> bool:
        pass

    def is_running(self) -> bool:
        pass

    def is_completed(self) -> bool:
        pass

    def is_failed(self) -> bool:
        pass

    def is_crashed(self) -> bool:
        pass

    def is_cancelled(self) -> bool:
        pass

    def is_cancelling(self) -> bool:
        pass

    def is_final(self) -> bool:
        pass

    def is_paused(self) -> bool:
        pass

    def fresh_copy(self, **kwargs: Any) -> Self:
        """
        Return a fresh copy of the state with a new ID.
        """
        pass

    @overload
    def result(self, raise_on_failure: Literal[True] = ...) -> Any: ...

    @overload
    def result(
        self, raise_on_failure: Literal[False] = False
    ) -> Union[Any, Exception]: ...

    @overload
    def result(self, raise_on_failure: bool = ...) -> Union[Any, Exception]: ...

    def result(self, raise_on_failure: bool = True) -> Union[Any, Exception]:
        # Backwards compatible `result` handling on the server-side schema
        pass

    def to_state_create(self) -> "StateCreate":
        pass

    def __repr__(self) -> str:
        """
        Generates a complete state representation appropriate for introspection
        and debugging, including the result:

        `MyCompletedState(message="my message", type=COMPLETED, result=...)`
        """
        pass

    def __str__(self) -> str:
        """
        Generates a simple state representation appropriate for logging:

        `MyCompletedState("my message", type=COMPLETED)`
        """
        pass

    def __hash__(self) -> int:
        pass


def Scheduled(
    scheduled_time: Optional[DateTime] = None,
    cls: type[_State] = State,
    **kwargs: Any,
) -> _State:
    """Convenience function for creating `Scheduled` states.

    Returns:
        State: a Scheduled state
    """
    pass


def Completed(cls: type[_State] = State, **kwargs: Any) -> _State:
    """Convenience function for creating `Completed` states.

    Returns:
        State: a Completed state
    """
    pass


def Running(cls: type[_State] = State, **kwargs: Any) -> _State:
    """Convenience function for creating `Running` states.

    Returns:
        State: a Running state
    """
    pass


def Failed(cls: type[_State] = State, **kwargs: Any) -> _State:
    """Convenience function for creating `Failed` states.

    Returns:
        State: a Failed state
    """
    pass


def Crashed(cls: type[_State] = State, **kwargs: Any) -> _State:
    """Convenience function for creating `Crashed` states.

    Returns:
        State: a Crashed state
    """
    pass


def Cancelling(cls: type[_State] = State, **kwargs: Any) -> _State:
    """Convenience function for creating `Cancelling` states.

    Returns:
        State: a Cancelling state
    """
    pass


def Cancelled(cls: type[_State] = State, **kwargs: Any) -> _State:
    """Convenience function for creating `Cancelled` states.

    Returns:
        State: a Cancelled state
    """
    pass


def Pending(cls: type[_State] = State, **kwargs: Any) -> _State:
    """Convenience function for creating `Pending` states.

    Returns:
        State: a Pending state
    """
    pass


def Paused(
    cls: type[_State] = State,
    timeout_seconds: Optional[int] = None,
    pause_expiration_time: Optional[DateTime] = None,
    reschedule: bool = False,
    pause_key: Optional[str] = None,
    **kwargs: Any,
) -> _State:
    """Convenience function for creating `Paused` states.

    Returns:
        State: a Paused state
    """
    pass


def Suspended(
    cls: type[_State] = State,
    timeout_seconds: Optional[int] = None,
    pause_expiration_time: Optional[DateTime] = None,
    pause_key: Optional[str] = None,
    **kwargs: Any,
) -> _State:
    """Convenience function for creating `Suspended` states.

    Returns:
        State: a Suspended state
    """
    pass


def AwaitingRetry(
    cls: type[_State] = State,
    scheduled_time: Optional[DateTime] = None,
    **kwargs: Any,
) -> _State:
    """Convenience function for creating `AwaitingRetry` states.

    Returns:
        State: an AwaitingRetry state
    """
    pass


def AwaitingConcurrencySlot(
    cls: type[_State] = State,
    scheduled_time: Optional[DateTime] = None,
    **kwargs: Any,
) -> _State:
    """Convenience function for creating `AwaitingConcurrencySlot` states.

    Returns:
        State: an AwaitingConcurrencySlot state
    """
    pass


def Submitting(cls: type[_State] = State, **kwargs: Any) -> _State:
    """Convenience function for creating `Submitting` states.

    Returns:
        State: a Submitting state
    """
    pass


def InfrastructurePending(cls: type[_State] = State, **kwargs: Any) -> _State:
    """Convenience function for creating `InfrastructurePending` states.

    Returns:
        State: an InfrastructurePending state
    """
    pass


def Retrying(cls: type[_State] = State, **kwargs: Any) -> _State:
    """Convenience function for creating `Retrying` states.

    Returns:
        State: a Retrying state
    """
    pass


def Late(
    cls: type[_State] = State,
    scheduled_time: Optional[DateTime] = None,
    **kwargs: Any,
) -> _State:
    """Convenience function for creating `Late` states.

    Returns:
        State: a Late state
    """
    pass
