from __future__ import annotations

import asyncio
import datetime
import inspect
import logging
import threading
import time
from asyncio import CancelledError
from contextlib import ExitStack, asynccontextmanager, contextmanager, nullcontext
from dataclasses import dataclass, field
from datetime import timedelta
from functools import partial
from textwrap import dedent
from typing import (
    TYPE_CHECKING,
    Any,
    AsyncGenerator,
    Callable,
    Coroutine,
    Generator,
    Generic,
    Literal,
    Optional,
    Sequence,
    Type,
    TypeVar,
    Union,
    overload,
)
from uuid import UUID, uuid4

import anyio
from opentelemetry import trace
from typing_extensions import ParamSpec, Self

import prefect.states
import prefect.types._datetime
from prefect._internal.compatibility import deprecated
from prefect._internal.uuid7 import uuid7
from prefect._states import (
    exception_to_crashed_state_sync,
    exception_to_failed_state_sync,
    return_value_to_state_sync,
)
from prefect.cache_policies import CachePolicy
from prefect.client.orchestration import PrefectClient, SyncPrefectClient, get_client
from prefect.client.schemas import TaskRun
from prefect.client.schemas.objects import (
    ConcurrencyLeaseHolder,
    RunInput,
    State,
    StateDetails,
    TaskRunPolicy,
)
from prefect.concurrency._asyncio import concurrency as _aconcurrency
from prefect.concurrency._sync import concurrency as _concurrency
from prefect.concurrency.context import ConcurrencyContext
from prefect.context import (
    AssetContext,
    AsyncClientContext,
    FlowRunContext,
    SyncClientContext,
    TagsContext,
    TaskRunContext,
    hydrated_context,
)
from prefect.events.schemas.events import Event as PrefectEvent
from prefect.exceptions import (
    Abort,
    Pause,
    PrefectException,
    TerminationSignal,
    UpstreamTaskError,
)
from prefect.logging.loggers import get_logger, patch_print, task_run_logger
from prefect.results import (
    ResultRecord,
    _format_user_supplied_storage_key,  # type: ignore[reportPrivateUsage]
    get_result_store,
    should_persist_result,
)
from prefect.settings import (
    PREFECT_DEBUG_MODE,
    PREFECT_TASKS_REFRESH_CACHE,
)
from prefect.settings.context import get_current_settings
from prefect.states import (
    AwaitingRetry,
    Completed,
    Failed,
    Pending,
    Retrying,
    Running,
    exception_to_crashed_state,
    exception_to_failed_state,
    return_value_to_state,
)
from prefect.telemetry.run_telemetry import RunTelemetry
from prefect.transactions import (
    AsyncTransaction,
    IsolationLevel,
    Transaction,
    atransaction,
    transaction,
)
from prefect.utilities._engine import dynamic_key_for_task_run, get_hook_name
from prefect.utilities.annotations import NotSet
from prefect.utilities.asyncutils import run_coro_as_sync
from prefect.utilities.callables import call_with_parameters, parameters_to_args_kwargs
from prefect.utilities.collections import visit_collection
from prefect.utilities.engine import (
    collect_task_run_inputs_sync,
    emit_task_run_state_change_event,
    link_state_to_task_run_result,
    resolve_to_final_result,
)
from prefect.utilities.math import clamped_poisson_interval
from prefect.utilities.timeout import timeout, timeout_async

if TYPE_CHECKING:
    from prefect.tasks import OneOrManyFutureOrResult, Task

P = ParamSpec("P")
R = TypeVar("R")

BACKOFF_MAX = 10


def _create_task_run_locally(
    task: "Task[Any, Any]",
    id: Optional[UUID] = None,
    parameters: Optional[dict[str, Any]] = None,
    flow_run_context: Optional[FlowRunContext] = None,
    parent_task_run_context: Optional[TaskRunContext] = None,
    wait_for: Optional["OneOrManyFutureOrResult[Any]"] = None,
    extra_task_inputs: Optional[dict[str, set[RunInput]]] = None,
) -> TaskRun:
    """
    Create a local TaskRun object for use by SyncTaskRunEngine.

    This function creates a TaskRun in memory without persisting to the server.
    It is used for sync task execution to avoid async overhead.

    Note: This function does not support deferred tasks.
    """
    pass


class TaskRunTimeoutError(TimeoutError):
    """Raised when a task run exceeds its timeout."""


@dataclass
class BaseTaskRunEngine(Generic[P, R]):
    task: Union["Task[P, R]", "Task[P, Coroutine[Any, Any, R]]"]
    logger: logging.Logger = field(default_factory=lambda: get_logger("engine"))
    parameters: Optional[dict[str, Any]] = None
    task_run: Optional[TaskRun] = None
    retries: int = 0
    wait_for: Optional["OneOrManyFutureOrResult[Any]"] = None
    context: Optional[dict[str, Any]] = None
    # holds the return value from the user code
    _return_value: Union[R, Type[NotSet]] = NotSet
    # holds the exception raised by the user code, if any
    _raised: Union[Exception, BaseException, Type[NotSet]] = NotSet
    _initial_run_context: Optional[TaskRunContext] = None
    _is_started: bool = False
    _task_name_set: bool = False
    _last_event: Optional[PrefectEvent] = None
    _telemetry: RunTelemetry = field(default_factory=RunTelemetry)

    def __post_init__(self) -> None:
        pass

    @property
    def state(self) -> State:
        pass

    def is_cancelled(self) -> bool:
        pass

    def compute_transaction_key(self) -> Optional[str]:
        pass

    def _resolve_parameters(self):
        pass

    def _set_custom_task_run_name(self):
        pass

    def _wait_for_dependencies(self):
        pass

    @deprecated.deprecated_callable(
        start_date=datetime.datetime(2025, 8, 21),
        end_date=datetime.datetime(2025, 11, 21),
        help="This method is no longer used and will be removed in a future version.",
    )
    def record_terminal_state_timing(self, state: State) -> None:
        pass

    def is_running(self) -> bool:
        """Whether or not the engine is currently running a task."""
        pass

    def log_finished_message(self) -> None:
        pass

    def handle_rollback(self, txn: Transaction) -> None:
        pass


@dataclass
class SyncTaskRunEngine(BaseTaskRunEngine[P, R]):
    task_run: Optional[TaskRun] = None
    _client: Optional[SyncPrefectClient] = None

    @property
    def client(self) -> SyncPrefectClient:
        pass

    def can_retry(self, exc_or_state: Exception | State[R]) -> bool:
        pass

    def call_hooks(self, state: Optional[State] = None) -> None:
        pass

    def begin_run(self) -> None:
        pass

    def set_state(self, state: State[R], force: bool = False) -> State[R]:
        pass

    def result(self, raise_on_failure: bool = True) -> "Union[R, State, None]":
        pass

    def handle_success(
        self, result: R, transaction: Transaction
    ) -> Union[ResultRecord[R], None, Coroutine[Any, Any, R], R]:
        # Handle the case where the task explicitly returns a failed state, in
        # which case we should retry the task if it has retries left.
        pass

    def handle_retry(self, exc_or_state: Exception | State[R]) -> bool:
        """Handle any task run retries.

        - If the task has retries left, and the retry condition is met, set the task to retrying and return True.
        - If the task has a retry delay, place in AwaitingRetry state with a delayed scheduled time.
        - If the task has no retries left, or the retry condition is not met, return False.
        """
        pass

    def handle_exception(self, exc: Exception) -> None:
        # If the task fails, and we have retries left, set the task to retrying.
        pass

    def handle_timeout(self, exc: TimeoutError) -> None:
        pass

    def handle_crash(self, exc: BaseException) -> None:
        pass

    @contextmanager
    def setup_run_context(self, client: Optional[SyncPrefectClient] = None):
        pass

    @contextmanager
    def asset_context(self):
        pass

    @contextmanager
    def initialize_run(
        self,
        task_run_id: Optional[UUID] = None,
        dependencies: Optional[dict[str, set[RunInput]]] = None,
    ) -> Generator[Self, Any, Any]:
        """
        Enters a client context and creates a task run if needed.
        """
        pass

    def wait_until_ready(self) -> None:
        """Sync version: Waits until the scheduled time (if its the future), then enters Running."""
        pass

    # --------------------------
    #
    # The following methods compose the main task run loop
    #
    # --------------------------

    @contextmanager
    def start(
        self,
        task_run_id: Optional[UUID] = None,
        dependencies: Optional[dict[str, set[RunInput]]] = None,
    ) -> Generator[None, None, None]:
        pass

    @contextmanager
    def transaction_context(self) -> Generator[Transaction, None, None]:
        # refresh cache setting is now repurposes as overwrite transaction record
        pass

    @contextmanager
    def run_context(self):
        # reenter the run context to ensure it is up to date for every run
        pass

    def call_task_fn(
        self, transaction: Transaction
    ) -> Union[ResultRecord[Any], None, Coroutine[Any, Any, R], R]:
        """
        Convenience method to call the task function. Returns a coroutine if the
        task is async.
        """
        pass


@dataclass
class AsyncTaskRunEngine(BaseTaskRunEngine[P, R]):
    task_run: TaskRun | None = None
    _client: Optional[PrefectClient] = None

    @property
    def client(self) -> PrefectClient:
        pass

    async def can_retry(self, exc_or_state: Exception | State[R]) -> bool:
        pass

    async def call_hooks(self, state: Optional[State] = None) -> None:
        pass

    async def begin_run(self) -> None:
        pass

    async def set_state(self, state: State, force: bool = False) -> State:
        pass

    async def result(self, raise_on_failure: bool = True) -> "Union[R, State, None]":
        pass

    async def handle_success(
        self, result: R, transaction: AsyncTransaction
    ) -> Union[ResultRecord[R], None, Coroutine[Any, Any, R], R]:
        pass

    async def handle_retry(self, exc_or_state: Exception | State[R]) -> bool:
        """Handle any task run retries.

        - If the task has retries left, and the retry condition is met, set the task to retrying and return True.
        - If the task has a retry delay, place in AwaitingRetry state with a delayed scheduled time.
        - If the task has no retries left, or the retry condition is not met, return False.
        """
        pass

    async def handle_exception(self, exc: Exception) -> None:
        # If the task fails, and we have retries left, set the task to retrying.
        pass

    async def handle_timeout(self, exc: TimeoutError) -> None:
        pass

    async def handle_crash(self, exc: BaseException) -> None:
        pass

    @asynccontextmanager
    async def setup_run_context(self, client: Optional[PrefectClient] = None):
        pass

    @asynccontextmanager
    async def asset_context(self):
        pass

    @asynccontextmanager
    async def initialize_run(
        self,
        task_run_id: Optional[UUID] = None,
        dependencies: Optional[dict[str, set[RunInput]]] = None,
    ) -> AsyncGenerator[Self, Any]:
        """
        Enters a client context and creates a task run if needed.
        """
        pass

    async def wait_until_ready(self) -> None:
        """Waits until the scheduled time (if its the future), then enters Running."""
        pass

    # --------------------------
    #
    # The following methods compose the main task run loop
    #
    # --------------------------

    @asynccontextmanager
    async def start(
        self,
        task_run_id: Optional[UUID] = None,
        dependencies: Optional[dict[str, set[RunInput]]] = None,
    ) -> AsyncGenerator[None, None]:
        pass

    @asynccontextmanager
    async def transaction_context(self) -> AsyncGenerator[AsyncTransaction, None]:
        # refresh cache setting is now repurposes as overwrite transaction record
        pass

    @asynccontextmanager
    async def run_context(self):
        # reenter the run context to ensure it is up to date for every run
        pass

    async def call_task_fn(
        self, transaction: AsyncTransaction
    ) -> Union[ResultRecord[Any], None, Coroutine[Any, Any, R], R]:
        """
        Convenience method to call the task function. Returns a coroutine if the
        task is async.
        """
        pass


def run_task_sync(
    task: "Task[P, R]",
    task_run_id: Optional[UUID] = None,
    task_run: Optional[TaskRun] = None,
    parameters: Optional[dict[str, Any]] = None,
    wait_for: Optional["OneOrManyFutureOrResult[Any]"] = None,
    return_type: Literal["state", "result"] = "result",
    dependencies: Optional[dict[str, set[RunInput]]] = None,
    context: Optional[dict[str, Any]] = None,
) -> Union[R, State, None]:
    pass


async def run_task_async(
    task: "Task[P, R]",
    task_run_id: Optional[UUID] = None,
    task_run: Optional[TaskRun] = None,
    parameters: Optional[dict[str, Any]] = None,
    wait_for: Optional["OneOrManyFutureOrResult[Any]"] = None,
    return_type: Literal["state", "result"] = "result",
    dependencies: Optional[dict[str, set[RunInput]]] = None,
    context: Optional[dict[str, Any]] = None,
) -> Union[R, State, None]:
    pass


def run_generator_task_sync(
    task: "Task[P, R]",
    task_run_id: Optional[UUID] = None,
    task_run: Optional[TaskRun] = None,
    parameters: Optional[dict[str, Any]] = None,
    wait_for: Optional["OneOrManyFutureOrResult[Any]"] = None,
    return_type: Literal["state", "result"] = "result",
    dependencies: Optional[dict[str, set[RunInput]]] = None,
    context: Optional[dict[str, Any]] = None,
) -> Generator[R, None, None]:
    pass


async def run_generator_task_async(
    task: "Task[P, R]",
    task_run_id: Optional[UUID] = None,
    task_run: Optional[TaskRun] = None,
    parameters: Optional[dict[str, Any]] = None,
    wait_for: Optional["OneOrManyFutureOrResult[Any]"] = None,
    return_type: Literal["state", "result"] = "result",
    dependencies: Optional[dict[str, set[RunInput]]] = None,
    context: Optional[dict[str, Any]] = None,
) -> AsyncGenerator[R, None]:
    pass


@overload
def run_task(
    task: "Task[P, R]",
    task_run_id: Optional[UUID] = None,
    task_run: Optional[TaskRun] = None,
    parameters: Optional[dict[str, Any]] = None,
    wait_for: Optional["OneOrManyFutureOrResult[Any]"] = None,
    return_type: Literal["state"] = "state",
    dependencies: Optional[dict[str, set[RunInput]]] = None,
    context: Optional[dict[str, Any]] = None,
) -> State[R]: ...


@overload
def run_task(
    task: "Task[P, R]",
    task_run_id: Optional[UUID] = None,
    task_run: Optional[TaskRun] = None,
    parameters: Optional[dict[str, Any]] = None,
    wait_for: Optional["OneOrManyFutureOrResult[Any]"] = None,
    return_type: Literal["result"] = "result",
    dependencies: Optional[dict[str, set[RunInput]]] = None,
    context: Optional[dict[str, Any]] = None,
) -> R: ...


def run_task(
    task: "Task[P, Union[R, Coroutine[Any, Any, R]]]",
    task_run_id: Optional[UUID] = None,
    task_run: Optional[TaskRun] = None,
    parameters: Optional[dict[str, Any]] = None,
    wait_for: Optional["OneOrManyFutureOrResult[Any]"] = None,
    return_type: Literal["state", "result"] = "result",
    dependencies: Optional[dict[str, set[RunInput]]] = None,
    context: Optional[dict[str, Any]] = None,
) -> Union[R, State, None, Coroutine[Any, Any, Union[R, State, None]]]:
    """
    Runs the provided task.

    Args:
        task: The task to run
        task_run_id: The ID of the task run; if not provided, a new task run
            will be created
        task_run: The task run object; if not provided, a new task run
            will be created
        parameters: The parameters to pass to the task
        wait_for: A list of futures to wait for before running the task
        return_type: The return type to return; either "state" or "result"
        dependencies: A dictionary of task run inputs to use for dependency tracking
        context: A dictionary containing the context to use for the task run; only
            required if the task is running on in a remote environment

    Returns:
        The result of the task run
    """
    pass
