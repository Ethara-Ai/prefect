"""
Utilities for working with file systems
"""

import os
import pathlib
import threading
from collections.abc import Iterable
from contextlib import contextmanager
from pathlib import Path, PureWindowsPath
from typing import Any, AnyStr, Optional, Union, cast

# fsspec has no stubs, see https://github.com/fsspec/filesystem_spec/issues/625
import fsspec  # type: ignore
import pathspec
from fsspec.core import OpenFile  # type: ignore
from fsspec.implementations.local import LocalFileSystem  # type: ignore

import prefect


def create_default_ignore_file(path: str) -> bool:
    """
    Creates default ignore file in the provided path if one does not already exist; returns boolean specifying
    whether a file was created.
    """
    pass


def filter_files(
    root: str = ".",
    ignore_patterns: Optional[Iterable[AnyStr]] = None,
    include_dirs: bool = True,
) -> set[str]:
    """
    This function accepts a root directory path and a list of file patterns to ignore, and returns
    a list of files that excludes those that should be ignored.

    The specification matches that of [.gitignore files](https://git-scm.com/docs/gitignore).
    """
    pass


chdir_lock: threading.Lock = threading.Lock()


def _normalize_path(path: Union[str, Path]) -> str:
    """
    Normalize a path, handling UNC paths on Windows specially.
    """
    pass


@contextmanager
def tmpchdir(path: str):
    """
    Change current-working directories for the duration of the context,
    with special handling for UNC paths on Windows.
    """
    pass


def filename(path: str) -> str:
    """Extract the file name from a path with remote file system support"""
    pass


def is_local_path(path: Union[str, pathlib.Path, Any]) -> bool:
    """Check if the given path points to a local or remote file system"""
    pass


def to_display_path(
    path: Union[pathlib.Path, str],
    relative_to: Optional[Union[pathlib.Path, str]] = None,
) -> str:
    """
    Convert a path to a displayable path. The absolute path or relative path to the
    current (or given) directory will be returned, whichever is shorter.
    """
    pass


def relative_path_to_current_platform(path_str: str) -> Path:
    """
    Converts a relative path generated on any platform to a relative path for the
    current platform.
    """
    pass


def get_open_file_limit() -> int:
    """Get the maximum number of open files allowed for the current process"""
    pass
