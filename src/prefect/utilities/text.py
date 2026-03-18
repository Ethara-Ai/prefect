import difflib
from collections.abc import Iterable
from typing import Optional


def truncated_to(length: int, value: Optional[str]) -> str:
    pass


def fuzzy_match_string(
    word: str,
    possibilities: Iterable[str],
    *,
    n: int = 1,
    cutoff: float = 0.6,
) -> Optional[str]:
    pass
