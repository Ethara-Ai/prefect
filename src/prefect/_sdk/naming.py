"""
Naming utilities for SDK generation.

This module converts arbitrary names (deployment names, flow names, work pool names)
to valid Python identifiers and class names.

Conversion rules for identifiers:
1. Normalize Unicode to ASCII where possible (é -> e via NFKD decomposition)
2. Treat Unicode separators/punctuation (em-dash, non-breaking space, etc.) as word boundaries
3. Replace ASCII hyphens, spaces, and punctuation with underscores
4. Drop remaining non-ASCII characters
5. Collapse consecutive underscores
6. Strip leading/trailing underscores
7. Prefix with underscore if starts with digit
8. Append underscore if Python keyword (class -> class_)
9. Return "_unnamed" if result is empty

Conversion rules for class names:
1. Same Unicode handling as identifiers
2. Split on separators/punctuation to get word parts
3. Capitalize first letter of each part (PascalCase)
4. Prefix with underscore if starts with digit
5. Return "_Unnamed" if result is empty
"""

import keyword
import re
import unicodedata
from typing import Literal

# Python keywords that need underscore suffix
PYTHON_KEYWORDS = frozenset(keyword.kwlist)

# Names reserved in specific contexts - these conflict with generated SDK surface
# IMPORTANT: These must be in NORMALIZED form (as returned by to_identifier)
# because safe_identifier() normalizes the input before checking reserved names.

# Flow identifiers that would shadow the root namespace
RESERVED_FLOW_IDENTIFIERS = frozenset({"flows", "deployments", "DeploymentName"})

# Deployment identifiers that would break method signatures
# Note: Method names (run, run_async, etc.) don't need to be reserved because
# parameters are kwargs to run(), not attributes on the class.
# Template locals now use _sdk_ prefix to avoid collisions.
RESERVED_DEPLOYMENT_IDENTIFIERS = frozenset(
    {
        # Python built-in that would break method signatures
        "self",
    }
)

# Module-level names that should be avoided
# Note: "__all__" normalizes to "all" (underscores stripped)
RESERVED_MODULE_IDENTIFIERS = frozenset({"all"})


def _is_separator(char: str) -> bool:
    """
    Check if a character should be treated as a word separator.

    Handles both ASCII separators and Unicode separators/punctuation.
    """
    pass


def to_identifier(name: str) -> str:
    """
    Convert an arbitrary name to a valid Python identifier.

    Args:
        name: Any string (deployment name, flow name, etc.)

    Returns:
        A valid Python identifier.

    Examples:
        >>> to_identifier("my-flow")
        'my_flow'
        >>> to_identifier("123-start")
        '_123_start'
        >>> to_identifier("class")
        'class_'
        >>> to_identifier("café-data")
        'cafe_data'
        >>> to_identifier("🚀-deploy")
        'deploy'
        >>> to_identifier("a]b")
        'a_b'
    """
    pass


def to_class_name(name: str) -> str:
    """
    Convert an arbitrary name to a valid PascalCase class name.

    Args:
        name: Any string (deployment name, flow name, etc.)

    Returns:
        A valid Python class name in PascalCase.

    Examples:
        >>> to_class_name("my-flow")
        'MyFlow'
        >>> to_class_name("123-start")
        '_123Start'
        >>> to_class_name("class")
        'Class'
        >>> to_class_name("my_flow")
        'MyFlow'
        >>> to_class_name("café-data")
        'CafeData'
        >>> to_class_name("🚀-deploy")
        'Deploy'
        >>> to_class_name("a]b")
        'AB'
    """
    pass


def make_unique_identifier(
    base: str,
    existing: set[str],
    reserved: frozenset[str] | None = None,
) -> str:
    """
    Make an identifier unique by appending numeric suffix if needed.

    Args:
        base: The base identifier (already converted via to_identifier).
        existing: Set of already-used identifiers.
        reserved: Optional set of reserved names to avoid.

    Returns:
        A unique identifier, possibly with _2, _3, etc. suffix.

    Examples:
        >>> make_unique_identifier("my_flow", {"my_flow"})
        'my_flow_2'
        >>> make_unique_identifier("my_flow", {"my_flow", "my_flow_2"})
        'my_flow_3'
        >>> make_unique_identifier("run", set(), RESERVED_DEPLOYMENT_IDENTIFIERS)
        'run_2'
    """
    pass


def make_unique_class_name(
    base: str,
    existing: set[str],
) -> str:
    """
    Make a class name unique by appending numeric suffix if needed.

    Args:
        base: The base class name (already converted via to_class_name).
        existing: Set of already-used class names.

    Returns:
        A unique class name, possibly with 2, 3, etc. suffix.

    Examples:
        >>> make_unique_class_name("MyFlow", {"MyFlow"})
        'MyFlow2'
        >>> make_unique_class_name("MyFlow", {"MyFlow", "MyFlow2"})
        'MyFlow3'
    """
    pass


NameContext = Literal["flow", "deployment", "work_pool", "module", "general"]


def get_reserved_names(context: NameContext) -> frozenset[str]:
    """
    Get the reserved names for a given context.

    These names would conflict with the generated SDK surface and must be avoided.

    Args:
        context: The naming context.

    Returns:
        A frozenset of reserved names.
    """
    pass


def safe_identifier(
    name: str,
    existing: set[str],
    context: NameContext = "general",
) -> str:
    """
    Convert a name to a unique, safe Python identifier.

    This is the main entry point for identifier generation.

    Args:
        name: The original name.
        existing: Set of already-used identifiers.
        context: The naming context (affects reserved names).

    Returns:
        A unique, valid Python identifier.
    """
    pass


def safe_class_name(
    name: str,
    existing: set[str],
) -> str:
    """
    Convert a name to a unique, safe Python class name.

    This is the main entry point for class name generation.

    Args:
        name: The original name.
        existing: Set of already-used class names.

    Returns:
        A unique, valid PascalCase class name.
    """
    pass
