"""
Union type utilities for SDK generation.

This module provides bracket and quote-aware union type handling.
"""


def split_union_top_level(type_str: str) -> list[str]:
    """
    Split a union type string on " | " only at the top level.

    This is bracket and quote-aware, so it won't split inside:
    - Brackets: list[str | int] stays intact
    - Quotes: Literal['a | b'] stays intact

    Args:
        type_str: A type annotation string, possibly containing unions.

    Returns:
        List of individual type parts.
    """
    pass


def flatten_union(types: list[str]) -> str:
    """
    Flatten and deduplicate union type parts.

    Handles nested unions (e.g., "str | int" combined with "str | None")
    by splitting on " | " at the top level only (bracket- and quote-aware),
    deduplicating, and placing None at the end.

    Args:
        types: List of type strings, possibly containing unions.

    Returns:
        A single union type string with duplicates removed and None at end.
    """
    pass
