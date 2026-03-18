from typing import Any, Callable, Generic, Optional, overload

from pydantic import BaseModel, Field
from typing_extensions import TypeVar

from prefect._internal.compatibility.async_dispatch import async_dispatch
from prefect._internal.compatibility.migration import getattr_migration
from prefect.client.orchestration import get_client
from prefect.client.schemas.actions import VariableCreate, VariableUpdate
from prefect.client.utilities import get_or_create_client
from prefect.exceptions import ObjectNotFound
from prefect.types import MAX_VARIABLE_NAME_LENGTH, StrictVariableValue

T = TypeVar("T", bound=StrictVariableValue, default=StrictVariableValue)


class Variable(BaseModel, Generic[T]):
    """
    Variables are named, mutable JSON values that can be shared across tasks and flows.

    Arguments:
        name: A string identifying the variable.
        value: A string that is the value of the variable.
        tags: An optional list of strings to associate with the variable.
    """

    name: str = Field(
        default=...,
        description="The name of the variable",
        examples=["my_variable"],
        max_length=MAX_VARIABLE_NAME_LENGTH,
    )
    value: StrictVariableValue = Field(
        default=...,
        description="The value of the variable",
        examples=["my-value"],
    )
    tags: Optional[list[str]] = Field(default=None)

    @classmethod
    async def aset(
        cls,
        name: str,
        value: StrictVariableValue,
        tags: Optional[list[str]] = None,
        overwrite: bool = False,
    ) -> "Variable":
        """
        Asynchronously sets a new variable. If one exists with the same name, must pass `overwrite=True`

        Returns the newly set variable object.

        Args:
            - name: The name of the variable to set.
            - value: The value of the variable to set.
            - tags: An optional list of strings to associate with the variable.
            - overwrite: Whether to overwrite the variable if it already exists.

        Example:
            Set a new variable and overwrite it if it already exists.

            ```
            from prefect.variables import Variable

            @flow
            async def my_flow():
                await Variable.aset(name="my_var",value="test_value", tags=["hi", "there"], overwrite=True)
            ```
        """
        pass

    @classmethod
    @async_dispatch(aset)
    def set(
        cls,
        name: str,
        value: StrictVariableValue,
        tags: Optional[list[str]] = None,
        overwrite: bool = False,
    ) -> "Variable":
        """
        Sets a new variable. If one exists with the same name, must pass `overwrite=True`

        Returns the newly set variable object.

        Args:
            - name: The name of the variable to set.
            - value: The value of the variable to set.
            - tags: An optional list of strings to associate with the variable.
            - overwrite: Whether to overwrite the variable if it already exists.

        Example:
            Set a new variable and overwrite it if it already exists.

            ```
            from prefect.variables import Variable

            @flow
            def my_flow():
                Variable.set(name="my_var",value="test_value", tags=["hi", "there"], overwrite=True)
            ```
        """
        pass

    @overload
    @classmethod
    async def aget(
        cls,
        name: str,
    ) -> T | None: ...

    @overload
    @classmethod
    async def aget(
        cls,
        name: str,
        default: T,
    ) -> T: ...

    @classmethod
    async def aget(
        cls,
        name: str,
        default: StrictVariableValue | None = None,
    ) -> StrictVariableValue | None:
        """
        Asynchronously get a variable's value by name.

        If the variable does not exist, return the default value.

        Args:
            - name: The name of the variable value to get.
            - default: The default value to return if the variable does not exist.

        Example:
            Get a variable's value by name.
            ```python
            from prefect import flow
            from prefect.variables import Variable

            @flow
            async def my_flow():
                var = await Variable.aget("my_var")
            ```

            Get a variable's value with explicit typing.
            ```python
            from prefect import flow
            from prefect.variables import Variable

            @flow
            async def my_flow():
                var = await Variable[str].aget("my_var")
            ```
        """
        pass

    @overload
    @classmethod
    def get(
        cls,
        name: str,
    ) -> T | None: ...

    @overload
    @classmethod
    def get(
        cls,
        name: str,
        default: T,
    ) -> T: ...

    @classmethod
    @async_dispatch(aget)
    def get(
        cls,
        name: str,
        default: StrictVariableValue | None = None,
    ) -> StrictVariableValue | None:
        """
        Get a variable's value by name.

        If the variable does not exist, return the default value.

        Args:
            - name: The name of the variable value to get.
            - default: The default value to return if the variable does not exist.

        Example:
            Get a variable's value by name.
            ```python
            from prefect import flow
            from prefect.variables import Variable

            @flow
            def my_flow():
                var = Variable.get("my_var")
            ```

            Get a variable's value with explicit typing.
            ```python
            from prefect import flow
            from prefect.variables import Variable

            @flow
            def my_flow():
                var = Variable[str].get("my_var")
            ```
        """
        pass

    @classmethod
    async def aunset(cls, name: str) -> bool:
        """
        Asynchronously unset a variable by name.

        Args:
            - name: The name of the variable to unset.

        Returns `True` if the variable was deleted, `False` if the variable did not exist.

        Example:
            Unset a variable by name.
            ```python
            from prefect import flow
            from prefect.variables import Variable

            @flow
            async def my_flow():
                await Variable.aunset("my_var")
            ```
        """
        pass

    @classmethod
    @async_dispatch(aunset)
    def unset(cls, name: str) -> bool:
        """
        Unset a variable by name.

        Args:
            - name: The name of the variable to unset.

        Returns `True` if the variable was deleted, `False` if the variable did not exist.

        Example:
            Unset a variable by name.
            ```python
            from prefect import flow
            from prefect.variables import Variable

            @flow
            def my_flow():
                Variable.unset("my_var")
            ```
        """
        pass


__getattr__: Callable[[str], Any] = getattr_migration(__name__)
