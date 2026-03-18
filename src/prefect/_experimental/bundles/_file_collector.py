"""
File collection utilities for bundles.

This module provides the FileCollector class for collecting files matching
user-provided patterns from a base directory. Handles single files, directory
patterns, glob patterns, and negation patterns with gitignore-style matching.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from enum import Enum, auto
from pathlib import Path

import pathspec
import pathspec.util

from prefect._experimental.bundles._ignore_filter import (
    IgnoreFilter,
    check_sensitive_files,
    emit_excluded_warning,
)
from prefect._experimental.bundles._path_resolver import (
    PathValidationError,
    normalize_path_separator,
    resolve_with_symlink_check,
    validate_path_input,
)

logger = logging.getLogger(__name__)

# Large file threshold - files exceeding this size trigger a warning
LARGE_FILE_THRESHOLD = 10 * 1024 * 1024  # 10 MB

# Default exclusion patterns - common generated/cached directories and files
# that users typically don't want bundled. Uses gitignore-style patterns.
DEFAULT_EXCLUSIONS = [
    # Python
    "__pycache__/",
    "*.pyc",
    "*.pyo",
    "*.egg-info/",
    # Version control
    ".git/",
    ".hg/",
    ".svn/",
    # Package managers
    "node_modules/",
    ".venv/",
    "venv/",
    # IDEs
    ".idea/",
    ".vscode/",
    # OS files
    ".DS_Store",
    "Thumbs.db",
]


class PatternType(Enum):
    """Type of file pattern."""

    SINGLE_FILE = auto()
    DIRECTORY = auto()
    GLOB = auto()
    NEGATION = auto()


# Characters that indicate a glob pattern
GLOB_WILDCARDS = {"*", "?", "["}


def _is_glob_pattern(pattern: str) -> bool:
    """
    Check if a pattern contains glob wildcards.

    Patterns starting with '!' are negation patterns (handled separately),
    not glob patterns.

    Args:
        pattern: The pattern string to check.

    Returns:
        True if pattern contains glob wildcards, False otherwise.
    """
    pass


@dataclass
class CollectionResult:
    """
    Result of file collection operation.

    Attributes:
        files: List of collected file paths (resolved, absolute).
        warnings: List of warning messages (e.g., zero-match patterns).
        total_size: Sum of all collected file sizes in bytes.
        patterns_matched: Mapping of pattern -> list of files that matched.
    """

    files: list[Path] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    total_size: int = 0
    patterns_matched: dict[str, list[Path]] = field(default_factory=dict)


class FileCollector:
    """
    Collects files matching user patterns from a base directory.

    Usage:
        collector = FileCollector(Path("/project/flows"))
        result = collector.collect(["config.yaml", "data/", "data/input.csv"])
        for file in result.files:
            print(file)

    Security:
        - All paths are validated against directory traversal attacks
        - Symlinks are followed but must resolve within base directory
        - Absolute paths are rejected
    """

    def __init__(self, base_dir: Path) -> None:
        """
        Initialize FileCollector with a base directory.

        Args:
            base_dir: Base directory for file collection. All patterns
                     are resolved relative to this directory.
        """
        self.base_dir = base_dir.resolve()
        self._collected_files: set[Path] = set()  # Track for deduplication

    def collect(self, patterns: list[str]) -> CollectionResult:
        """
        Collect files matching the given patterns.

        Supports single file patterns, directory patterns, glob patterns, and
        negation patterns. Patterns are processed in order (gitignore-style):
        - Inclusion patterns add files to the collection
        - Negation patterns (starting with !) remove files from the current collection

        Pattern order matters: negation at position N only removes files that were
        already collected by patterns 1 to N-1. For example:
        - ["*.json", "!fixtures/*.json"] = all JSON except fixtures
        - ["!fixtures/*.json", "*.json"] = all JSON (negation had nothing to negate)

        Directory patterns collect all files recursively, excluding hidden files
        and common generated directories (see DEFAULT_EXCLUSIONS).

        Args:
            patterns: List of file patterns (e.g., ["config.yaml", "data/", "!*.test.py"])

        Returns:
            CollectionResult with collected files, warnings, and metadata.

        Raises:
            PathValidationError: If any pattern attempts directory traversal,
                               uses absolute paths, or contains invalid characters.
        """
        pass

    def _process_negation(self, pattern: str) -> list[Path]:
        """
        Process a negation pattern and return files to exclude.

        Args:
            pattern: Negation pattern starting with '!' (e.g., "!*.test.py")

        Returns:
            List of files that match the negation pattern and should be excluded.
        """
        pass

    def _classify_pattern(self, pattern: str) -> PatternType:
        """
        Classify a pattern to determine how to process it.

        Classification order:
        1. Negation patterns (starts with !)
        2. Glob patterns (contains *, ?, [ but not starting with !)
        3. Directory patterns (existing directory)
        4. Single file patterns (default)

        Args:
            pattern: The pattern string to classify.

        Returns:
            PatternType indicating how to process the pattern.
        """
        pass

    def _collect_directory(self, pattern: str) -> list[Path]:
        """
        Collect all files from a directory recursively.

        Excludes hidden files (dotfiles), hidden directories, and files matching
        DEFAULT_EXCLUSIONS patterns.

        Args:
            pattern: Directory path pattern (e.g., "data/", "data")

        Returns:
            List of collected file paths within the directory.

        Raises:
            PathValidationError: If pattern fails validation.
        """
        pass

    def _collect_glob(self, pattern: str) -> list[Path]:
        """
        Collect files matching a glob pattern.

        Uses pathspec library with gitwildmatch syntax for gitignore-compatible
        pattern matching. Excludes hidden files and DEFAULT_EXCLUSIONS.

        Args:
            pattern: Glob pattern (e.g., "*.json", "**/*.csv", "data/*.txt")

        Returns:
            List of collected file paths matching the pattern.
        """
        pass

    def _matches_exclusion(self, rel_path: str) -> bool:
        """
        Check if a relative path matches any DEFAULT_EXCLUSIONS pattern.

        Args:
            rel_path: Path relative to the collected directory.

        Returns:
            True if the path should be excluded, False otherwise.
        """
        pass

    def _validate_file_path(self, file_path: Path) -> Path | None:
        """
        Validate a file path, checking for symlinks and containment.

        Args:
            file_path: Absolute file path to validate.

        Returns:
            Resolved file path if valid, None if file doesn't exist or is broken symlink.

        Raises:
            PathValidationError: If path escapes base directory.
        """
        pass

    def _collect_single_file(self, pattern: str) -> list[Path]:
        """
        Collect a single file by its path pattern.

        Args:
            pattern: File path pattern (e.g., "config.yaml", "data/input.csv")

        Returns:
            List containing the resolved file path if it exists, empty list otherwise.

        Raises:
            PathValidationError: If pattern fails validation (traversal, absolute, etc.)
        """
        pass


def format_collection_summary(result: CollectionResult) -> str:
    """
    Format a human-readable summary of collection results.

    Args:
        result: CollectionResult from file collection.

    Returns:
        Human-readable summary string like "Collected 12 files (2.3 MB)"
    """
    pass


def preview_collection(
    base_dir: Path,
    patterns: list[str],
) -> dict:
    """
    Preview file collection without bundling.

    This function performs file collection but returns a preview dict
    instead of modifying any state. Useful for CLI preview commands
    and debugging pattern matching. Integrates .prefectignore filtering
    and sensitive file detection.

    Args:
        base_dir: Base directory for file collection.
        patterns: List of file patterns to match.

    Returns:
        Dictionary containing:
        - files: List of relative file paths (strings)
        - file_count: Number of files matched
        - total_size: Total size in bytes
        - total_size_human: Human-readable size string
        - warnings: List of warning messages
        - patterns_matched: Dict of pattern -> match count
        - excluded_by_ignore: List of files excluded by .prefectignore
        - sensitive_warnings: List of warnings for sensitive files
    """
    pass


__all__ = [
    "CollectionResult",
    "DEFAULT_EXCLUSIONS",
    "FileCollector",
    "LARGE_FILE_THRESHOLD",
    "PatternType",
    "format_collection_summary",
    "preview_collection",
]
