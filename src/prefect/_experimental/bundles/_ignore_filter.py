"""
Ignore filtering utilities for bundles.

This module provides the IgnoreFilter class for filtering collected files
through cascading .prefectignore patterns. It supports gitignore-style
pattern syntax and cascades patterns from project root and flow directory.

Key features:
- Cascading .prefectignore loading (project root + flow directory)
- gitignore-compatible pattern matching via pathspec.GitIgnoreSpec
- Auto-exclusion of .prefectignore file itself
- Warnings for explicit includes that are excluded by ignore patterns
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from pathlib import Path

import pathspec

logger = logging.getLogger(__name__)

# Hardcoded patterns for sensitive files that should trigger warnings.
# These files are still collected (warning only, not blocked), but users
# are advised to add them to .prefectignore if they don't want them bundled.
SENSITIVE_PATTERNS = [
    ".env*",  # Environment files
    "*.pem",  # SSL certificates
    "*.key",  # Private keys
    "credentials.*",  # Credentials files
    "*_rsa",  # RSA keys
    "*.p12",  # PKCS12 certificates
    "secrets.*",  # Secrets files
]


@dataclass
class FilterResult:
    """
    Result of filtering files through .prefectignore patterns.

    Attributes:
        included_files: List of files that passed filtering.
        excluded_by_ignore: List of files excluded by .prefectignore patterns.
        explicitly_excluded: List of warning messages for user-explicit patterns
            that were excluded by .prefectignore.
    """

    included_files: list[Path] = field(default_factory=list)
    excluded_by_ignore: list[Path] = field(default_factory=list)
    explicitly_excluded: list[str] = field(default_factory=list)


def find_project_root(start_dir: Path) -> Path | None:
    """
    Find the nearest parent directory containing pyproject.toml.

    Walks up the directory tree from start_dir looking for a directory
    containing pyproject.toml, which indicates a Python project root.

    Args:
        start_dir: Directory to start searching from.

    Returns:
        Path to project root directory, or None if not found.
    """
    pass


def _read_ignore_file(path: Path) -> list[str]:
    """
    Read an ignore file, stripping comments and blank lines.

    Args:
        path: Path to the ignore file.

    Returns:
        List of pattern strings (no comments, no blanks).
    """
    pass


def load_ignore_patterns(flow_dir: Path) -> list[str]:
    """
    Load patterns from cascading .prefectignore files.

    Load order (patterns combined via union):
    1. Project root .prefectignore (if found via pyproject.toml detection)
    2. Flow directory .prefectignore (if different from project root)

    Missing .prefectignore files emit debug log, not warning.

    Args:
        flow_dir: Flow file's directory (base for relative paths).

    Returns:
        Combined list of pattern strings from all .prefectignore files.
    """
    pass


class IgnoreFilter:
    """
    Filters collected files through .prefectignore patterns.

    Loads patterns from cascading .prefectignore files (project root
    and flow directory) and provides filtering via gitignore-style
    pattern matching.

    Usage:
        filter = IgnoreFilter(Path("/project/flows"))
        result = filter.filter(collected_files)
        for file in result.included_files:
            print(file)

    The .prefectignore file itself is always auto-excluded from results.
    """

    def __init__(self, flow_dir: Path) -> None:
        """
        Initialize IgnoreFilter with flow directory.

        Args:
            flow_dir: Base directory for file collection (typically flow file's parent).
        """
        pass

    def _load_patterns(self) -> None:
        """Load patterns and compile into pathspec."""
        pass

    def filter(
        self,
        files: list[Path],
        explicit_patterns: list[str] | None = None,
    ) -> FilterResult:
        """
        Filter files through .prefectignore patterns.

        Args:
            files: List of file paths to filter.
            explicit_patterns: Optional list of patterns that the user explicitly
                included. If a file matches both an explicit pattern AND is
                excluded by .prefectignore, a warning is added to explicitly_excluded.

        Returns:
            FilterResult with included_files, excluded_by_ignore, and
            explicitly_excluded warnings.
        """
        pass

    def _matches_explicit_pattern(self, rel_path: str, pattern: str) -> bool:
        """
        Check if a relative path matches an explicit pattern.

        Simple matching - checks if the pattern is the same as the
        relative path or if the path ends with the pattern.

        Args:
            rel_path: Relative file path (e.g., "data/input.csv")
            pattern: User-provided pattern (e.g., "input.csv" or "data/input.csv")

        Returns:
            True if the path matches the pattern.
        """
        pass


def check_sensitive_files(files: list[Path], base_dir: Path) -> list[str]:
    """
    Check if any files match sensitive patterns and return warnings.

    Sensitive files are still collected (warning only, not blocked), but
    users are advised to add them to .prefectignore if they don't want
    them bundled.

    Args:
        files: List of file paths to check.
        base_dir: Base directory for relative path calculation.

    Returns:
        List of warning strings for files matching sensitive patterns.
    """
    pass


def emit_excluded_warning(
    excluded: list[Path], base_dir: Path, limit: int = 10
) -> None:
    """
    Emit a batched warning for files excluded by .prefectignore.

    The warning lists up to `limit` files, then shows "and N more" for
    any additional files.

    Args:
        excluded: List of excluded file paths.
        base_dir: Base directory for relative path calculation.
        limit: Maximum number of file names to show (default 10).
    """
    pass


__all__ = [
    "FilterResult",
    "IgnoreFilter",
    "SENSITIVE_PATTERNS",
    "check_sensitive_files",
    "emit_excluded_warning",
    "find_project_root",
    "load_ignore_patterns",
]
