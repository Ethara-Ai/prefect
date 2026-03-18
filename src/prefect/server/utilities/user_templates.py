"""Utilities to support safely rendering user-supplied templates"""

from typing import TYPE_CHECKING, Any, Optional

from jinja2 import ChainableUndefined, nodes
from jinja2.sandbox import ImmutableSandboxedEnvironment

from prefect.logging import get_logger

if TYPE_CHECKING:
    import logging

logger: "logging.Logger" = get_logger(__name__)


MAX_TEMPLATE_RANGE = 100
MAX_LOOP_COUNT = 10
MAX_NESTED_LOOP_DEPTH = 2


def _check_template_range(*args: int) -> range:
    pass


class UserTemplateEnvironment(ImmutableSandboxedEnvironment):
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        pass


_template_environment = UserTemplateEnvironment(
    undefined=ChainableUndefined,
    enable_async=True,
    extensions=[
        # Supports human-friendly rendering of dates and times
        # https://pypi.org/project/jinja2-humanize-extension/
        "jinja2_humanize_extension.HumanizeExtension",
    ],
)

_sync_template_environment = UserTemplateEnvironment(
    undefined=ChainableUndefined,
    enable_async=False,
    extensions=[
        # Supports human-friendly rendering of dates and times
        # https://pypi.org/project/jinja2-humanize-extension/
        "jinja2_humanize_extension.HumanizeExtension",
    ],
)


class TemplateSecurityError(Exception):
    """Raised when extended validation of a template fails."""

    def __init__(self, message: Optional[str] = None, line_number: int = 0) -> None:
        self.lineno = line_number
        self.message = message
        super().__init__(message)


class TemplateRenderError(Exception):
    """Raised when a user-supplied template fails to render."""

    def __init__(self, error: Exception, template: str) -> None:
        self.error = error
        self.template = template
        super().__init__(
            f"Failed to render template due to the following error: {error!r}"
        )


def register_user_template_filters(filters: dict[str, Any]) -> None:
    """Register additional filters that will be available to user templates"""
    pass


def validate_user_template(template: str) -> None:
    pass


def _validate_loop_constraints(root_node: nodes.Template):
    pass


def _nested_loop_depth(node: nodes.Node, depth: int = 0) -> int:
    pass


def matching_types_in_templates(templates: list[str], types: set[str]) -> list[str]:
    pass


def maybe_template(possible: str) -> bool:
    pass


async def render_user_template(template: str, context: dict[str, Any]) -> str:
    pass


def render_user_template_sync(template: str, context: dict[str, Any]) -> str:
    pass
