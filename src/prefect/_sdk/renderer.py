"""
SDK renderer module.

This module is responsible for converting SDKData into template-friendly
context and rendering the Jinja2 template to produce the final SDK file.
"""

import importlib.resources
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import jinja2

from prefect._sdk.models import DeploymentInfo, SDKData, WorkPoolInfo
from prefect._sdk.naming import safe_class_name, safe_identifier
from prefect._sdk.schema_converter import extract_fields_from_schema
from prefect._sdk.types import FieldInfo


@dataclass
class ParameterContext:
    """Processed parameter information for template rendering."""

    name: str
    """Safe Python identifier for the parameter."""

    original_name: str
    """Original parameter name from schema."""

    python_type: str
    """Python type annotation string."""

    required: bool
    """Whether the parameter is required."""

    has_default: bool
    """Whether the parameter has a default value."""

    default: Any
    """The default value, if any."""

    default_repr: str
    """Python repr of the default value for code generation."""

    description: str | None = None
    """Description from schema."""


@dataclass
class JobVariableContext:
    """Processed job variable information for template rendering."""

    name: str
    """Safe Python identifier for the job variable."""

    original_name: str
    """Original job variable name from schema."""

    python_type: str
    """Python type annotation string."""

    description: str | None = None
    """Description from schema."""


@dataclass
class WorkPoolContext:
    """Processed work pool information for template rendering."""

    class_name: str
    """Generated TypedDict class name (e.g., 'KubernetesPoolJobVariables')."""

    original_name: str
    """Original work pool name."""

    fields: list[JobVariableContext]
    """List of job variable fields."""


@dataclass
class DeploymentContext:
    """Processed deployment information for template rendering."""

    class_name: str
    """Generated class name (e.g., '_MyEtlFlowProduction')."""

    full_name: str
    """Full deployment name (e.g., 'my-etl-flow/production')."""

    work_pool_name: str | None
    """Name of the work pool, if any."""

    description: str | None
    """Deployment description for docstring."""

    required_params: list[ParameterContext]
    """Required flow parameters."""

    optional_params: list[ParameterContext]
    """Optional flow parameters."""

    has_job_variables: bool
    """Whether this deployment has job variables to configure."""

    job_variable_fields: list[JobVariableContext]
    """List of job variable fields for with_infra() method."""


@dataclass
class TemplateContext:
    """Complete context for template rendering."""

    metadata: dict[str, Any]
    """Generation metadata."""

    module_name: str
    """Output module name (for docstring examples)."""

    deployment_names: list[str]
    """List of all deployment full names."""

    work_pool_typeddicts: list[WorkPoolContext]
    """Work pool TypedDict definitions."""

    deployments: list[DeploymentContext]
    """Deployment class definitions."""


@dataclass
class RenderResult:
    """Result of SDK rendering."""

    code: str
    """The generated Python code."""

    warnings: list[str] = field(default_factory=list)
    """Warnings generated during rendering."""


def _safe_repr(value: Any) -> str:
    """
    Generate a safe repr for a value that can be used in generated code.

    Handles common types that appear in JSON Schema defaults.
    """
    pass


def _sanitize_docstring(text: str | None) -> str | None:
    """
    Sanitize text for use in docstrings.

    Handles edge cases like triple quotes that would break docstrings.
    """
    pass


def _make_optional(python_type: str) -> str:
    """
    Make a type optional (add | None) if it isn't already nullable.

    Avoids redundant `str | None | None` patterns when the schema type
    is already nullable.
    """
    pass


def _process_fields_to_params(
    fields: list[FieldInfo],
    existing_identifiers: set[str],
) -> tuple[list[ParameterContext], list[ParameterContext]]:
    """
    Convert FieldInfo objects to ParameterContext objects.

    Returns (required_params, optional_params) tuple.
    """
    pass


def _process_fields_to_job_variables(
    fields: list[FieldInfo],
    existing_identifiers: set[str],
) -> list[JobVariableContext]:
    """Convert FieldInfo objects to JobVariableContext objects."""
    pass


def _process_work_pool(
    work_pool: WorkPoolInfo,
    existing_class_names: set[str],
) -> tuple[WorkPoolContext | None, list[str]]:
    """
    Process a work pool into template context.

    Returns (context, warnings) tuple. Returns None context if no fields.
    """
    pass


def _process_deployment(
    deployment: DeploymentInfo,
    work_pools: dict[str, WorkPoolInfo],
    processed_work_pools: dict[str, WorkPoolContext],
    existing_class_names: set[str],
) -> tuple[DeploymentContext, list[str]]:
    """
    Process a deployment into template context.

    Returns (context, warnings) tuple.
    """
    pass


def build_template_context(
    data: SDKData,
    module_name: str,
) -> tuple[TemplateContext, list[str]]:
    """
    Convert SDKData to template-friendly context.

    Args:
        data: The SDK data from the API.
        module_name: The output module name (for docstring examples).

    Returns:
        A tuple of (TemplateContext, warnings).
    """
    pass


def _get_template() -> jinja2.Template:
    """Load the SDK template from package resources.

    Uses importlib.resources for robust access in different installation layouts
    (editable installs, wheels, etc.).
    """
    pass


def render_sdk(data: SDKData, output_path: Path) -> RenderResult:
    """
    Render the SDK template and write to file.

    Args:
        data: The SDK data from the API.
        output_path: Path to write the generated SDK file.

    Returns:
        RenderResult with the generated code and any warnings.
    """
    pass


def render_sdk_to_string(data: SDKData, module_name: str = "sdk") -> RenderResult:
    """
    Render the SDK template to a string without writing to file.

    Args:
        data: The SDK data from the API.
        module_name: The module name for docstring examples.

    Returns:
        RenderResult with the generated code and any warnings.
    """
    pass
