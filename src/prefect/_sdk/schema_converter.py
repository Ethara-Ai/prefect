"""
JSON Schema to Python type conversion for SDK generation.

This module converts JSON Schema definitions (like those from Pydantic models)
to Python type annotation strings suitable for TypedDict field definitions.

Limitations:
    - allOf: Returns the first $ref or non-Any type. Intersection semantics
      (combining constraints from multiple schemas) are not modeled.
    - Nested objects: Objects with properties return "dict[str, Any]". The
      template renderer in Phase 3 handles nested TypedDict generation.
    - External $ref: Only internal references (#/definitions/... and #/$defs/...)
      are supported. External URLs and other formats return Any with a warning.
    - Tuple constraints: prefixItems and items-as-list are converted to tuple[...],
      but minItems, maxItems, additionalItems, and unevaluatedItems are ignored.
    - patternProperties and propertyNames are not supported.

Note:
    To capture warnings during conversion, pass a ConversionContext and check
    its `conversion_warnings` list after calling json_schema_to_python_type().
"""

from typing import Any

from prefect._sdk.types import (
    CircularReferenceError,
    ConversionContext,
    FieldInfo,
)
from prefect._sdk.unions import flatten_union

# Re-export public types
__all__ = [
    "CircularReferenceError",
    "ConversionContext",
    "FieldInfo",
    "json_schema_to_python_type",
    "extract_fields_from_schema",
]


def json_schema_to_python_type(
    schema: dict[str, Any] | bool,
    context: ConversionContext | None = None,
) -> str:
    """
    Convert a JSON Schema to a Python type annotation string.

    Args:
        schema: A JSON Schema dict or boolean schema.
        context: Conversion context for tracking definitions and visited refs.
            Pass a context to capture warnings during conversion.

    Returns:
        A Python type annotation string (e.g., "str", "list[int]", "dict[str, Any]").

    Raises:
        CircularReferenceError: If a circular $ref is detected.

    Examples:
        >>> json_schema_to_python_type({"type": "string"})
        'str'
        >>> json_schema_to_python_type({"type": "array", "items": {"type": "integer"}})
        'list[int]'
        >>> json_schema_to_python_type({"anyOf": [{"type": "string"}, {"type": "null"}]})
        'str | None'
    """
    pass


def _resolve_ref(ref: str, context: ConversionContext) -> str:
    """Resolve a $ref pointer to its type."""
    pass


def _convert_any_of(variants: list[dict[str, Any]], context: ConversionContext) -> str:
    """Convert anyOf/oneOf to a union type with proper flattening."""
    pass


def _convert_all_of(variants: list[dict[str, Any]], context: ConversionContext) -> str:
    """
    Convert allOf to a type.

    Note: This does not model true intersection semantics. It returns the first
    $ref found, or the first non-Any variant. This is typically sufficient for
    Pydantic schemas where allOf is used to wrap a $ref with additional metadata.
    """
    pass


def _format_literal_value(value: Any) -> str | None:
    """
    Format a value for use in a Literal type annotation.

    Args:
        value: The value to format.

    Returns:
        A string representation suitable for Literal[], or None if unsupported.
    """
    pass


def _convert_enum(values: list[Any]) -> str:
    """Convert enum to Literal type."""
    pass


def _convert_const(value: Any) -> str:
    """Convert const to Literal type."""
    pass


def _convert_tuple(
    prefix_items: list[dict[str, Any]], context: ConversionContext
) -> str:
    """
    Convert prefixItems to tuple type.

    Note: Constraints like minItems, maxItems, additionalItems are not
    validated here - we generate the tuple type based solely on prefixItems.
    """
    pass


def _convert_type_array(
    types: list[str], schema: dict[str, Any], context: ConversionContext
) -> str:
    """Convert a type array (e.g., ["string", "null"]) to union type."""
    pass


def _convert_single_type(
    schema_type: str, schema: dict[str, Any], context: ConversionContext
) -> str:
    """Convert a single JSON Schema type to Python type."""
    pass


def _convert_array(schema: dict[str, Any], context: ConversionContext) -> str:
    """Convert array schema to list or tuple type."""
    pass


def _convert_object(schema: dict[str, Any], context: ConversionContext) -> str:
    """
    Convert object schema to dict type.

    Note: This always returns a dict type, not a TypedDict. Objects with
    defined properties are handled at a higher level (the template renderer)
    which generates named TypedDict classes. This converter only handles
    the type annotation for inline use.
    """
    pass


def extract_fields_from_schema(
    schema: dict[str, Any],
    required_fields: list[str] | None = None,
) -> tuple[list[FieldInfo], list[str]]:
    """
    Extract TypedDict field information from a JSON Schema.

    Args:
        schema: A JSON Schema dict with properties.
        required_fields: List of required field names. If None, uses schema's "required".

    Returns:
        A tuple of (fields, warnings) where fields is a list of FieldInfo objects.

    Note:
        A field is considered required (no NotRequired wrapper) if:
        - It is listed in the schema's "required" array AND
        - It does NOT have a "default" key in its property definition

        This matches Prefect's server-side parameter validation.
    """
    pass
