"""Text search query parser

Parses text search queries according to the following syntax:

- Space-separated terms → OR logic (include)
- Prefix with `-` or `!` → Exclude term
- Prefix with `+` → Required term (AND logic, future)
- Quote phrases → Match exact phrase
- Backslash escapes → Allow quotes within phrases (\")
- Case-insensitive, substring matching
- 200 character limit
"""

from dataclasses import dataclass, field


@dataclass
class TextSearchQuery:
    """Parsed text search query structure"""

    include: list[str] = field(default_factory=list)  # OR terms
    exclude: list[str] = field(default_factory=list)  # NOT terms (-/!)
    required: list[str] = field(default_factory=list)  # AND terms (+)


def parse_text_search_query(query: str) -> TextSearchQuery:
    """Parse a text search query string into structured components

    Args:
        query: The query string to parse

    Returns:
        TextSearchQuery with parsed include/exclude/required terms
    """
    pass


def _unescape_phrase(phrase: str) -> str:
    """Unescape quotes and backslashes in a quoted phrase"""
    pass
