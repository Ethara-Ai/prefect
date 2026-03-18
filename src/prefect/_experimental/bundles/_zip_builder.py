"""
Zip archive builder for file bundles.

This module provides the ZipBuilder class for packaging collected files into a
sidecar zip archive with content-addressed storage key derivation using SHA256
hashes.
"""

from __future__ import annotations

import hashlib
import logging
import shutil
import tempfile
import zipfile
from dataclasses import dataclass
from pathlib import Path

logger = logging.getLogger(__name__)

# Size of chunks for reading files when computing hash (64KB)
HASH_CHUNK_SIZE = 65536

# Warning threshold for zip file size (50MB)
ZIP_SIZE_WARNING_THRESHOLD = 50 * 1024 * 1024


@dataclass
class ZipResult:
    """
    Result of building a zip archive.

    Attributes:
        zip_path: Path to the temporary zip file.
        sha256_hash: Lowercase hex digest of the zip content.
        storage_key: Content-addressed storage key in format "files/{hash}.zip".
        size_bytes: Size of the zip file in bytes.
    """

    zip_path: Path
    sha256_hash: str
    storage_key: str
    size_bytes: int


class ZipBuilder:
    """
    Builds zip archives from collected files with content-addressed naming.

    Files are added to the zip with their relative paths preserved, using
    forward slashes regardless of platform. The resulting zip uses SHA256
    content hashing for deduplication across deployments.

    Usage:
        builder = ZipBuilder(Path("/project"))
        result = builder.build([
            Path("/project/data/input.csv"),
            Path("/project/config.yaml"),
        ])
        # Upload result.zip_path using result.storage_key
        builder.cleanup()

    The caller is responsible for calling cleanup() when done with the zip file.
    """

    def __init__(self, base_dir: Path) -> None:
        """
        Initialize ZipBuilder with a base directory.

        Args:
            base_dir: Base directory for computing relative paths.
                     All files must be within this directory.
        """
        self.base_dir = base_dir.resolve()
        self._temp_dir: str | None = None

    def build(self, files: list[Path]) -> ZipResult:
        """
        Build a zip archive from the given files.

        Files are sorted by relative path before adding to ensure deterministic
        hash computation regardless of input order.

        Args:
            files: List of absolute file paths to include in the zip.
                  All files must be within base_dir.

        Returns:
            ZipResult containing path to zip, hash, storage key, and size.
        """
        pass

    def _compute_hash(self, zip_path: Path) -> str:
        """
        Compute SHA256 hash of a file using chunked reading.

        Args:
            zip_path: Path to the file to hash.

        Returns:
            Lowercase hex digest of the SHA256 hash.
        """
        pass

    def _emit_size_warning(
        self, zip_path: Path, files: list[Path], size_bytes: int
    ) -> None:
        """
        Emit a warning about large zip file size.

        Args:
            zip_path: Path to the zip file.
            files: List of files included in the zip.
            size_bytes: Size of the zip file in bytes.
        """
        pass

    def cleanup(self) -> None:
        """
        Remove the temporary directory and zip file.

        Safe to call multiple times or before build().
        """
        pass


__all__ = [
    "HASH_CHUNK_SIZE",
    "ZIP_SIZE_WARNING_THRESHOLD",
    "ZipBuilder",
    "ZipResult",
]
