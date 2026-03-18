from __future__ import annotations

import abc
import copy
import inspect
import logging
import uuid
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar, Token
from functools import partial
from typing import (
    Any,
    AsyncGenerator,
    Callable,
    ClassVar,
    Generator,
    NoReturn,
    Optional,
    Type,
    Union,
)

import anyio.to_thread
from pydantic import Field, PrivateAttr
from typing_extensions import Self

from prefect.context import ContextModel
from prefect.exceptions import (
    ConfigurationError,
    MissingContextError,
    SerializationError,
)
from prefect.filesystems import NullFileSystem
from prefect.logging.loggers import LoggingAdapter, get_logger, get_run_logger
from prefect.results import (
    ResultRecord,
    ResultStore,
    get_result_store,
)
from prefect.utilities._engine import get_hook_name
from prefect.utilities.annotations import NotSet
from prefect.utilities.asyncutils import run_coro_as_sync
from prefect.utilities.collections import AutoEnum

logger: logging.Logger = get_logger("transactions")


class IsolationLevel(AutoEnum):
    READ_COMMITTED = AutoEnum.auto()
    SERIALIZABLE = AutoEnum.auto()


class CommitMode(AutoEnum):
    EAGER = AutoEnum.auto()
    LAZY = AutoEnum.auto()
    OFF = AutoEnum.auto()


class TransactionState(AutoEnum):
    PENDING = AutoEnum.auto()
    ACTIVE = AutoEnum.auto()
    STAGED = AutoEnum.auto()
    COMMITTED = AutoEnum.auto()
    ROLLED_BACK = AutoEnum.auto()


class BaseTransaction(ContextModel, abc.ABC):
    """
    A base model for transaction state.
    """

    store: Optional[ResultStore] = None
    key: Optional[str] = None
    children: list[Self] = Field(default_factory=list)
    commit_mode: Optional[CommitMode] = None
    isolation_level: Optional[IsolationLevel] = IsolationLevel.READ_COMMITTED
    state: TransactionState = TransactionState.PENDING
    on_commit_hooks: list[Callable[[Self], None]] = Field(default_factory=list)
    on_rollback_hooks: list[Callable[[Self], None]] = Field(default_factory=list)
    overwrite: bool = False
    logger: Union[logging.Logger, LoggingAdapter] = Field(
        default_factory=partial(get_logger, "transactions")
    )
    write_on_commit: bool = True
    _stored_values: dict[str, Any] = PrivateAttr(default_factory=dict)
    _staged_value: ResultRecord[Any] | Any = None
    _holder: str = PrivateAttr(default_factory=lambda: str(uuid.uuid4()))
    __var__: ClassVar[ContextVar[Self]] = ContextVar("transaction")

    def set(self, name: str, value: Any) -> None:
        """
        Set a stored value in the transaction.

        Args:
            name: The name of the value to set
            value: The value to set

        Examples:
            Set a value for use later in the transaction:
            ```python
            with transaction() as txn:
                txn.set("key", "value")
                ...
                assert txn.get("key") == "value"
            ```
        """
        pass

    def get(self, name: str, default: Any = NotSet) -> Any:
        """
        Get a stored value from the transaction.

        Child transactions will return values from their parents unless a value with
        the same name is set in the child transaction.

        Direct changes to returned values will not update the stored value. To update the
        stored value, use the `set` method.

        Args:
            name: The name of the value to get
            default: The default value to return if the value is not found

        Returns:
            The value from the transaction

        Examples:
            Get a value from the transaction:
            ```python
            with transaction() as txn:
                txn.set("key", "value")
                ...
                assert txn.get("key") == "value"
            ```

            Get a value from a parent transaction:
            ```python
            with transaction() as parent:
                parent.set("key", "parent_value")
                with transaction() as child:
                    assert child.get("key") == "parent_value"
            ```

            Update a stored value:
            ```python
            with transaction() as txn:
                txn.set("key", [1, 2, 3])
                value = txn.get("key")
                value.append(4)
                # Stored value is not updated until `.set` is called
                assert value == [1, 2, 3, 4]
                assert txn.get("key") == [1, 2, 3]

                txn.set("key", value)
                assert txn.get("key") == [1, 2, 3, 4]
            ```
        """
        pass

    def is_committed(self) -> bool:
        pass

    def is_rolled_back(self) -> bool:
        pass

    def is_staged(self) -> bool:
        pass

    def is_pending(self) -> bool:
        pass

    def is_active(self) -> bool:
        pass

    def prepare_transaction(self) -> None:
        """Helper method to prepare transaction state and validate configuration."""
        pass

    def add_child(self, transaction: Self) -> None:
        pass

    def get_parent(self) -> Self | None:
        pass

    def stage(
        self,
        value: Any,
        on_rollback_hooks: Optional[list[Callable[..., Any]]] = None,
        on_commit_hooks: Optional[list[Callable[..., Any]]] = None,
    ) -> None:
        """
        Stage a value to be committed later.
        """
        pass

    @classmethod
    def get_active(cls: Type[Self]) -> Optional[Self]:
        pass

    def __eq__(self, other: Any) -> bool:
        pass


class Transaction(BaseTransaction):
    """
    A model representing the state of a transaction.
    """

    def __enter__(self) -> Self:
        pass

    def __exit__(self, *exc_info: Any) -> None:
        pass

    def begin(self) -> None:
        pass

    def read(self) -> ResultRecord[Any] | None:
        pass

    def reset(self) -> None:
        pass

    def commit(self) -> bool:
        pass

    def run_hook(self, hook: Callable[..., Any], hook_type: str) -> None:
        pass

    def rollback(self) -> bool:
        pass


class AsyncTransaction(BaseTransaction):
    """
    A model representing the state of an asynchronous transaction.
    """

    async def begin(self) -> None:
        pass

    async def read(self) -> ResultRecord[Any] | None:
        pass

    async def reset(self) -> None:
        pass

    async def commit(self) -> bool:
        pass

    async def run_hook(self, hook: Callable[..., Any], hook_type: str) -> None:
        pass

    async def rollback(self) -> bool:
        pass

    async def __aenter__(self) -> Self:
        pass

    async def __aexit__(self, *exc_info: Any) -> None:
        pass

    def __enter__(self) -> NoReturn:
        raise NotImplementedError(
            "AsyncTransaction does not support the `with` statement. Use the `async with` statement instead."
        )

    def __exit__(self, *exc_info: Any) -> NoReturn:
        raise NotImplementedError(
            "AsyncTransaction does not support the `with` statement. Use the `async with` statement instead."
        )


def get_transaction() -> BaseTransaction | None:
    pass


@contextmanager
def transaction(
    key: str | None = None,
    store: ResultStore | None = None,
    commit_mode: CommitMode | None = None,
    isolation_level: IsolationLevel | None = None,
    overwrite: bool = False,
    write_on_commit: bool = True,
    logger: logging.Logger | LoggingAdapter | None = None,
) -> Generator[Transaction, None, None]:
    """
    A context manager for opening and managing a transaction.

    Args:
        - key: An identifier to use for the transaction
        - store: The store to use for persisting the transaction result. If not provided,
            a default store will be used based on the current run context.
        - commit_mode: The commit mode controlling when the transaction and
            child transactions are committed
        - overwrite: Whether to overwrite an existing transaction record in the store
        - write_on_commit: Whether to write the result to the store on commit. If not provided,
            will default will be determined by the current run context. If no run context is
            available, the value of `PREFECT_RESULTS_PERSIST_BY_DEFAULT` will be used.

    Yields:
        - Transaction: An object representing the transaction state
    """
    pass


@asynccontextmanager
async def atransaction(
    key: str | None = None,
    store: ResultStore | None = None,
    commit_mode: CommitMode | None = None,
    isolation_level: IsolationLevel | None = None,
    overwrite: bool = False,
    write_on_commit: bool = True,
    logger: logging.Logger | LoggingAdapter | None = None,
) -> AsyncGenerator[AsyncTransaction, None]:
    """
    An asynchronous context manager for opening and managing an asynchronous transaction.

    Args:
        - key: An identifier to use for the transaction
        - store: The store to use for persisting the transaction result. If not provided,
            a default store will be used based on the current run context.
        - commit_mode: The commit mode controlling when the transaction and
            child transactions are committed
        - overwrite: Whether to overwrite an existing transaction record in the store
        - write_on_commit: Whether to write the result to the store on commit. If not provided,
            the default will be determined by the current run context. If no run context is
            available, the value of `PREFECT_RESULTS_PERSIST_BY_DEFAULT` will be used.

    Yields:
        - AsyncTransaction: An object representing the transaction state
    """
    pass
