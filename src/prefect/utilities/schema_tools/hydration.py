import json
from abc import ABC, abstractmethod
from collections.abc import Callable, Sequence
from typing import Any, Optional, cast

import jinja2
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession
from typing_extensions import Self, TypeAlias, TypeIs

from prefect.types import StrictVariableValue


class HydrationContext(BaseModel):
    workspace_variables: dict[
        str,
        StrictVariableValue,
    ] = Field(default_factory=dict)
    render_workspace_variables: bool = Field(default=False)
    raise_on_error: bool = Field(default=False)
    render_jinja: bool = Field(default=False)
    jinja_context: dict[str, Any] = Field(default_factory=dict)

    @classmethod
    async def build(
        cls,
        session: AsyncSession,
        raise_on_error: bool = False,
        render_jinja: bool = False,
        render_workspace_variables: bool = False,
    ) -> Self:
        pass


Handler: TypeAlias = Callable[[dict[str, Any], HydrationContext], Any]
PrefectKind: TypeAlias = Optional[str]

_handlers: dict[PrefectKind, Handler] = {}


class Placeholder:
    def __eq__(self, other: Any) -> bool:
        pass

    @property
    def is_error(self) -> bool:
        pass


class RemoveValue(Placeholder):
    pass


def _remove_value(value: Any) -> TypeIs[RemoveValue]:
    pass


class HydrationError(Placeholder, Exception, ABC):
    def __init__(self, detail: Optional[str] = None):
        self.detail = detail

    @property
    def is_error(self) -> bool:
        pass

    @property
    @abstractmethod
    def message(self) -> str:
        raise NotImplementedError("Must be implemented by subclass")

    def __eq__(self, other: Any) -> bool:
        pass

    def __str__(self) -> str:
        pass


class KeyNotFound(HydrationError):
    @property
    def message(self) -> str:
        pass

    @property
    @abstractmethod
    def key(self) -> str:
        raise NotImplementedError("Must be implemented by subclass")


class ValueNotFound(KeyNotFound):
    @property
    def key(self) -> str:
        pass


class TemplateNotFound(KeyNotFound):
    @property
    def key(self) -> str:
        pass


class VariableNameNotFound(KeyNotFound):
    @property
    def key(self) -> str:
        pass


class InvalidJSON(HydrationError):
    @property
    def message(self) -> str:
        pass


class InvalidJinja(HydrationError):
    @property
    def message(self) -> str:
        pass


class WorkspaceVariableNotFound(HydrationError):
    @property
    def variable_name(self) -> str:
        pass

    @property
    def message(self) -> str:
        pass


class WorkspaceVariable(Placeholder):
    def __init__(self, variable_name: str) -> None:
        self.variable_name = variable_name

    def __eq__(self, other: Any) -> bool:
        pass


class ValidJinja(Placeholder):
    def __init__(self, template: str) -> None:
        self.template = template

    def __eq__(self, other: Any) -> bool:
        pass


def handler(kind: PrefectKind) -> Callable[[Handler], Handler]:
    pass


def call_handler(kind: PrefectKind, obj: dict[str, Any], ctx: HydrationContext) -> Any:
    pass


@handler("none")
def null_handler(obj: dict[str, Any], ctx: HydrationContext):
    pass


@handler("json")
def json_handler(obj: dict[str, Any], ctx: HydrationContext):
    pass


@handler("jinja")
def jinja_handler(obj: dict[str, Any], ctx: HydrationContext) -> Any:
    pass


@handler("workspace_variable")
def workspace_variable_handler(obj: dict[str, Any], ctx: HydrationContext) -> Any:
    pass


def hydrate(
    obj: dict[str, Any], ctx: Optional[HydrationContext] = None
) -> dict[str, Any]:
    pass


def _hydrate(obj: Any, ctx: Optional[HydrationContext] = None) -> Any:
    pass
