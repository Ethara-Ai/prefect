"""
Injected database interface dependencies
"""

from collections.abc import Generator
from contextlib import ExitStack, contextmanager
from functools import wraps
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Generic,
    Optional,
    Union,
    cast,
    overload,
)

from typing_extensions import (
    Concatenate,
    Never,
    ParamSpec,
    Self,
    TypeAlias,
    TypedDict,
    TypeVar,
)

from prefect.server.database.configurations import (
    AioSqliteConfiguration,
    AsyncPostgresConfiguration,
    BaseDatabaseConfiguration,
)
from prefect.server.database.interface import PrefectDBInterface
from prefect.server.utilities.database import get_dialect
from prefect.server.utilities.schemas import PrefectDescriptorBase
from prefect.settings import PREFECT_API_DATABASE_CONNECTION_URL

if TYPE_CHECKING:
    from prefect.server.database.orm_models import BaseORMConfiguration
    from prefect.server.database.query_components import BaseQueryComponents

P = ParamSpec("P")
R = TypeVar("R", infer_variance=True)
T = TypeVar("T", infer_variance=True)

_Function = Callable[P, R]
_Method = Callable[Concatenate[T, P], R]
_DBFunction: TypeAlias = Callable[Concatenate["PrefectDBInterface", P], R]
_DBMethod: TypeAlias = Callable[Concatenate[T, "PrefectDBInterface", P], R]


class _ModelDependencies(TypedDict):
    database_config: Optional[BaseDatabaseConfiguration]
    query_components: Optional["BaseQueryComponents"]
    orm: Optional["BaseORMConfiguration"]
    interface_class: Optional[type["PrefectDBInterface"]]


MODELS_DEPENDENCIES: _ModelDependencies = {
    "database_config": None,
    "query_components": None,
    "orm": None,
    "interface_class": None,
}


def provide_database_interface() -> PrefectDBInterface:
    """
    Get the current Prefect REST API database interface.

    If components of the interface are not set, defaults will be inferred
    based on the dialect of the connection URL.
    """
    pass


def inject_db(fn: Callable[P, R]) -> Callable[P, R]:
    """
    Decorator that provides a database interface to a function.

    The decorated function _must_ take a `db` kwarg and if a db is passed
    when called it will be used instead of creating a new one.

    """
    pass


@overload
def db_injector(func: _DBMethod[T, P, R]) -> _Method[T, P, R]: ...


@overload
def db_injector(func: _DBFunction[P, R]) -> _Function[P, R]: ...


def db_injector(
    func: Union[_DBMethod[T, P, R], _DBFunction[P, R]],
) -> Union[_Method[T, P, R], _Function[P, R]]:
    """
    Decorator to inject a PrefectDBInterface instance as the first positional
    argument to the decorated function.

    Unlike `inject_db`, which injects the database connection as a keyword
    argument, `db_injector` adds it explicitly as the first positional
    argument. This change enhances type hinting by making the dependency on
    PrefectDBInterface explicit in the function signature.

    When decorating a coroutine function, the result will continue to pass the
    iscoroutinefunction() test.

    Args:
        func: The function or method to decorate.

    Returns:
        A wrapped descriptor object which injects the PrefectDBInterface instance
        as the first argument to the function or method. This handles method
        binding transparently.

    """
    pass


class _FuncWrapper(Generic[P, R]):
    """Mixin class to delegate all attribute access to a wrapped function

    This helps compatibility and echos what the Python method wrapper object
    does, and makes subclasses transarent to many introspection techniques.

    """

    __slots__ = "_func"

    def __init__(self, func: Callable[P, R]) -> None:
        pass

    @property
    def __wrapped__(self) -> Callable[P, R]:
        """Access the underlying wrapped function"""
        pass

    if not TYPE_CHECKING:
        # Attribute hooks are guarded against typecheckers which then tend to
        # mark the class as 'anything goes' otherwise.

        def __getattr__(self, name: str) -> Any:
            pass

        def __setattr__(self, name: str, value: Any) -> None:
            pass

        def __delattr__(self, name: str) -> None:
            pass


# Descriptor object responsible for injecting the PrefectDBInterface instance.
# It has no docstring to encourage Python to find the wrapped callable docstring
# instead.
class DBInjector(
    PrefectDescriptorBase,
    _FuncWrapper[P, R],
    Generic[T, P, R],
):
    __slots__ = ("__name__",)

    __name__: str

    if TYPE_CHECKING:

        @overload
        def __new__(cls, func: _DBMethod[T, P, R]) -> "DBInjector[T, P, R]": ...

        @overload
        def __new__(cls, func: _DBFunction[P, R]) -> "DBInjector[None, P, R]": ...

        def __new__(
            cls, func: Union[_DBMethod[T, P, R], _DBFunction[P, R]]
        ) -> Union["DBInjector[T, P, R]", "DBInjector[None, P, R]"]: ...

    def __init__(self, func: Union[_DBMethod[T, P, R], _DBFunction[P, R]]) -> None:
        super().__init__(cast(Callable[P, R], func))

    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> R:
        pass

    def __set_name__(self, owner: type[T], name: str) -> None:
        pass

    @overload
    def __get__(self, instance: None, owner: type[T]) -> Self: ...

    @overload
    def __get__(
        self, instance: T, owner: Optional[type[T]] = None
    ) -> "_DBInjectorMethod[T, P, R]": ...

    @overload
    def __get__(self, instance: None, owner: None) -> Never: ...

    def __get__(
        self, instance: Optional[T], owner: Optional[type[T]] = None
    ) -> Union[Self, "_DBInjectorMethod[T, P, R]"]:
        pass

    def __repr__(self) -> str:
        pass

    # The __doc__ property can't be defined in a mix-in.

    @property
    def __doc__(self) -> Optional[str]:
        pass

    @__doc__.setter
    def __doc__(self, doc: Optional[str]) -> None:
        pass

    @__doc__.deleter
    def __doc__(self) -> None:  # type: ignore  # pyright doesn't like the override but it is fine
        pass


# Proxy object to handle db interface injecting for bound methods.
class _DBInjectorMethod(_FuncWrapper[P, R], Generic[T, P, R]):
    __slots__ = ("_owner",)
    _owner: T

    def __init__(self, owner: T, func: _DBFunction[P, R]) -> None:
        pass

    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> R:
        pass

    @property
    def __self__(self) -> T:
        pass

    def __repr__(self) -> str:
        pass

    # The __doc__ property can't be defined in a mix-in.

    @property
    def __doc__(self) -> Optional[str]:
        pass

    @__doc__.setter
    def __doc__(self, doc: Optional[str]) -> None:
        pass

    @__doc__.deleter
    def __doc__(self) -> None:  # type: ignore  # pyright doesn't like the override but it is fine
        pass


@contextmanager
def temporary_database_config(
    tmp_database_config: Optional[BaseDatabaseConfiguration],
) -> Generator[None, object, None]:
    """
    Temporarily override the Prefect REST API database configuration.
    When the context is closed, the existing database configuration will
    be restored.

    Args:
        tmp_database_config: Prefect REST API database configuration to inject.

    """
    pass


@contextmanager
def temporary_query_components(
    tmp_queries: Optional["BaseQueryComponents"],
) -> Generator[None, object, None]:
    """
    Temporarily override the Prefect REST API database query components.
    When the context is closed, the existing query components will
    be restored.

    Args:
        tmp_queries: Prefect REST API query components to inject.

    """
    pass


@contextmanager
def temporary_orm_config(
    tmp_orm_config: Optional["BaseORMConfiguration"],
) -> Generator[None, object, None]:
    """
    Temporarily override the Prefect REST API ORM configuration.
    When the context is closed, the existing orm configuration will
    be restored.

    Args:
        tmp_orm_config: Prefect REST API ORM configuration to inject.

    """
    pass


@contextmanager
def temporary_interface_class(
    tmp_interface_class: Optional[type["PrefectDBInterface"]],
) -> Generator[None, object, None]:
    """
    Temporarily override the Prefect REST API interface class When the context is closed,
    the existing interface will be restored.

    Args:
        tmp_interface_class: Prefect REST API interface class to inject.

    """
    pass


@contextmanager
def temporary_database_interface(
    tmp_database_config: Optional[BaseDatabaseConfiguration] = None,
    tmp_queries: Optional["BaseQueryComponents"] = None,
    tmp_orm_config: Optional["BaseORMConfiguration"] = None,
    tmp_interface_class: Optional[type["PrefectDBInterface"]] = None,
) -> Generator[None, object, None]:
    """
    Temporarily override the Prefect REST API database interface.

    Any interface components that are not explicitly provided will be
    cleared and inferred from the Prefect REST API database connection string
    dialect.

    When the context is closed, the existing database interface will
    be restored.

    Args:
        tmp_database_config: An optional Prefect REST API database configuration to inject.
        tmp_orm_config: An optional Prefect REST API ORM configuration to inject.
        tmp_queries: Optional Prefect REST API query components to inject.
        tmp_interface_class: Optional database interface class to inject

    """
    pass


def set_database_config(database_config: Optional[BaseDatabaseConfiguration]) -> None:
    """Set Prefect REST API database configuration."""
    pass


def set_query_components(query_components: Optional["BaseQueryComponents"]) -> None:
    """Set Prefect REST API query components."""
    pass


def set_orm_config(orm_config: Optional["BaseORMConfiguration"]) -> None:
    """Set Prefect REST API orm configuration."""
    pass


def set_interface_class(interface_class: Optional[type["PrefectDBInterface"]]) -> None:
    """Set Prefect REST API interface class."""
    pass
