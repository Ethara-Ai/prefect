from __future__ import annotations

import shutil
import subprocess
from copy import deepcopy
from pathlib import Path
from typing import (
    Any,
    Optional,
    Protocol,
    TypedDict,
    Union,
    runtime_checkable,
)
from urllib.parse import urlparse, urlsplit, urlunparse
from uuid import uuid4

import fsspec  # pyright: ignore[reportMissingTypeStubs]
from anyio import run_process
from pydantic import SecretStr

from prefect._internal.concurrency.api import create_call, from_async
from prefect._internal.urls import strip_auth_from_url
from prefect.blocks.core import Block, BlockNotSavedError
from prefect.blocks.system import Secret
from prefect.filesystems import ReadableDeploymentStorage, WritableDeploymentStorage
from prefect.logging.loggers import get_logger
from prefect.utilities.collections import visit_collection


@runtime_checkable
class RunnerStorage(Protocol):
    """
    A storage interface for a runner to use to retrieve
    remotely stored flow code.
    """

    def set_base_path(self, path: Path) -> None:
        """
        Sets the base path to use when pulling contents from remote storage to
        local storage.
        """
        ...

    @property
    def pull_interval(self) -> Optional[int]:
        """
        The interval at which contents from remote storage should be pulled to
        local storage. If None, remote storage will perform a one-time sync.
        """
        ...

    @property
    def destination(self) -> Path:
        """
        The local file path to pull contents from remote storage to.
        """
        ...

    async def pull_code(self) -> None:
        """
        Pulls contents from remote storage to the local filesystem.
        """
        ...

    def to_pull_step(self) -> dict[str, Any] | list[dict[str, Any]]:
        """
        Returns a dictionary representation of the storage object that can be
        used as a deployment pull step.
        """
        ...

    def __eq__(self, __value: Any) -> bool:
        """
        Equality check for runner storage objects.
        """
        ...


class GitCredentials(TypedDict, total=False):
    username: str
    access_token: str | Secret[str]


@runtime_checkable
class _GitCredentialsFormatter(Protocol):
    """
    Protocol for credential blocks that can format themselves for git URLs.

    Implementing this protocol allows credential blocks to own their auth
    formatting logic instead of having it centralized in core Prefect.

    This enables proper separation of concerns where each git provider
    (GitLab, GitHub, BitBucket) can handle their own authentication format
    requirements without core needing provider-specific knowledge.
    """

    def format_git_credentials(self, url: str) -> str:
        """
        Format and return the full git URL with credentials embedded.

        Args:
            url: The repository URL (e.g., "https://gitlab.com/org/repo.git").

        Returns:
            Complete URL with credentials embedded in the appropriate format for the provider.

        Examples:
            - GitLab PAT: "https://oauth2:my-token@gitlab.com/org/repo.git"
            - GitLab Deploy Token: "https://username:token@gitlab.com/org/repo.git"
            - GitHub: "https://my-token@github.com/org/repo.git"
            - BitBucket Cloud: "https://x-token-auth:my-token@bitbucket.org/org/repo.git"
            - BitBucket Server: "https://username:token@bitbucketserver.com/scm/project/repo.git"
        """
        ...


class GitRepository:
    """
    Pulls the contents of a git repository to the local filesystem.

    Parameters:
        url: The URL of the git repository to pull from
        credentials: A dictionary of credentials to use when pulling from the
            repository. If a username is provided, an access token must also be
            provided.
        name: The name of the repository. If not provided, the name will be
            inferred from the repository URL.
        branch: The branch to pull from. Defaults to "main".
        pull_interval: The interval in seconds at which to pull contents from
            remote storage to local storage. If None, remote storage will perform
            a one-time sync.
        directories: The directories to pull from the Git repository (uses git sparse-checkout)

    Examples:
        Pull the contents of a private git repository to the local filesystem:

        ```python
        from prefect.runner.storage import GitRepository

        storage = GitRepository(
            url="https://github.com/org/repo.git",
            credentials={"username": "oauth2", "access_token": "my-access-token"},
        )

        await storage.pull_code()
        ```
    """

    def __init__(
        self,
        url: str,
        credentials: Union[GitCredentials, Block, dict[str, Any], None] = None,
        name: str | None = None,
        branch: str | None = None,
        commit_sha: str | None = None,
        include_submodules: bool = False,
        pull_interval: int | None = 60,
        directories: list[str] | None = None,
    ):
        pass

    @property
    def destination(self) -> Path:
        pass

    def set_base_path(self, path: Path) -> None:
        pass

    @property
    def pull_interval(self) -> Optional[int]:
        pass

    @property
    def _repository_url_with_credentials(self) -> str:
        """Get the repository URL with credentials embedded."""
        pass

    @property
    def _git_config(self) -> list[str]:
        """Build a git configuration to use when running git commands."""
        pass

    async def is_sparsely_checked_out(self) -> bool:
        """
        Check if existing repo is sparsely checked out
        """
        pass

    async def is_shallow_clone(self) -> bool:
        """
        Check if the repository is a shallow clone
        """
        pass

    async def is_current_commit(self) -> bool:
        """
        Check if the current commit is the same as the commit SHA
        """
        pass

    async def pull_code(self) -> None:
        """
        Pulls the contents of the configured repository to the local filesystem.
        """
        pass

    async def _clone_repo(self):
        """
        Clones the repository into the local destination.
        """
        pass

    def __eq__(self, __value: Any) -> bool:
        pass

    def __repr__(self) -> str:
        pass

    def to_pull_step(self) -> dict[str, Any]:
        pass


class RemoteStorage:
    """
    Pulls the contents of a remote storage location to the local filesystem.

    Parameters:
        url: The URL of the remote storage location to pull from. Supports
            `fsspec` URLs. Some protocols may require an additional `fsspec`
            dependency to be installed. Refer to the
            [`fsspec` docs](https://filesystem-spec.readthedocs.io/en/latest/api.html#other-known-implementations)
            for more details.
        pull_interval: The interval in seconds at which to pull contents from
            remote storage to local storage. If None, remote storage will perform
            a one-time sync.
        **settings: Any additional settings to pass the `fsspec` filesystem class.

    Examples:
        Pull the contents of a remote storage location to the local filesystem:

        ```python
        from prefect.runner.storage import RemoteStorage

        storage = RemoteStorage(url="s3://my-bucket/my-folder")

        await storage.pull_code()
        ```

        Pull the contents of a remote storage location to the local filesystem
        with additional settings:

        ```python
        from prefect.runner.storage import RemoteStorage
        from prefect.blocks.system import Secret

        storage = RemoteStorage(
            url="s3://my-bucket/my-folder",
            # Use Secret blocks to keep credentials out of your code
            key=Secret.load("my-aws-access-key"),
            secret=Secret.load("my-aws-secret-key"),
        )

        await storage.pull_code()
        ```
    """

    def __init__(
        self,
        url: str,
        pull_interval: Optional[int] = 60,
        **settings: Any,
    ):
        self._url = url
        self._settings = settings
        self._logger = get_logger("runner.storage.remote-storage")
        self._storage_base_path = Path.cwd()
        self._pull_interval = pull_interval

    @staticmethod
    def _get_required_package_for_scheme(scheme: str) -> Optional[str]:
        # attempt to discover the package name for the given scheme
        # from fsspec's registry
        pass

    @property
    def _filesystem(self) -> fsspec.AbstractFileSystem:
        pass

    def set_base_path(self, path: Path) -> None:
        pass

    @property
    def pull_interval(self) -> Optional[int]:
        """
        The interval at which contents from remote storage should be pulled to
        local storage. If None, remote storage will perform a one-time sync.
        """
        pass

    @property
    def destination(self) -> Path:
        """
        The local file path to pull contents from remote storage to.
        """
        pass

    @property
    def _remote_path(self) -> Path:
        """
        The remote file path to pull contents from remote storage to.
        """
        pass

    async def pull_code(self) -> None:
        """
        Pulls contents from remote storage to the local filesystem.
        """
        pass

    def to_pull_step(self) -> dict[str, Any]:
        """
        Returns a dictionary representation of the storage object that can be
        used as a deployment pull step.
        """
        pass

    def __eq__(self, __value: Any) -> bool:
        """
        Equality check for runner storage objects.
        """
        pass

    def __repr__(self) -> str:
        pass


class BlockStorageAdapter:
    """
    A storage adapter for a storage block object to allow it to be used as a
    runner storage object.
    """

    def __init__(
        self,
        block: Union[ReadableDeploymentStorage, WritableDeploymentStorage],
        pull_interval: Optional[int] = 60,
    ):
        pass

    def set_base_path(self, path: Path) -> None:
        pass

    @property
    def pull_interval(self) -> Optional[int]:
        pass

    @property
    def destination(self) -> Path:
        pass

    async def pull_code(self) -> None:
        pass

    def to_pull_step(self) -> dict[str, Any]:
        # Give blocks the chance to implement their own pull step
        pass

    def __eq__(self, __value: Any) -> bool:
        pass


class LocalStorage:
    """
    Sets the working directory in the local filesystem.
    Parameters:
        Path: Local file path to set the working directory for the flow
    Examples:
        Sets the working directory for the local path to the flow:
        ```python
        from prefect.runner.storage import Localstorage
        storage = LocalStorage(
            path="/path/to/local/flow_directory",
        )
        ```
    """

    def __init__(
        self,
        path: str,
        pull_interval: Optional[int] = None,
    ):
        self._path = Path(path).resolve()
        self._logger = get_logger("runner.storage.local-storage")
        self._storage_base_path = Path.cwd()
        self._pull_interval = pull_interval

    @property
    def destination(self) -> Path:
        pass

    def set_base_path(self, path: Path) -> None:
        pass

    @property
    def pull_interval(self) -> Optional[int]:
        pass

    async def pull_code(self) -> None:
        # Local storage assumes the code already exists on the local filesystem
        # and does not need to be pulled from a remote location
        pass

    def to_pull_step(self) -> dict[str, Any]:
        """
        Returns a dictionary representation of the storage object that can be
        used as a deployment pull step.
        """
        pass

    def __eq__(self, __value: Any) -> bool:
        pass

    def __repr__(self) -> str:
        pass


def create_storage_from_source(
    source: str, pull_interval: Optional[int] = 60
) -> RunnerStorage:
    """
    Creates a storage object from a URL.

    Args:
        url: The URL to create a storage object from. Supports git and `fsspec`
            URLs.
        pull_interval: The interval at which to pull contents from remote storage to
            local storage

    Returns:
        RunnerStorage: A runner storage compatible object
    """
    pass


# Pattern-based error hints for git clone failures
_GIT_CLONE_ERROR_HINTS: list[tuple[str, str]] = [
    (
        "Authentication failed",
        "Hint: Check that your credentials or access token are correct and not expired.",
    ),
    (
        "repository not found",
        "Hint: Verify the repository URL and that you have access to it.",
    ),
    (
        "Could not resolve host",
        "Hint: Check your network connectivity and DNS settings.",
    ),
    (
        "Connection refused",
        "Hint: Check your network connectivity and DNS settings.",
    ),
    (
        "Permission denied",
        "Hint: Check your SSH key or token permissions.",
    ),
    (
        "destination path",
        "Hint: A stale working directory may exist. Consider removing it and retrying.",
    ),
    (
        "not found",
        "Hint: Verify the repository URL and that you have access to it.",
    ),
]


def _get_git_clone_error_hint(exc: subprocess.CalledProcessError) -> str | None:
    """Extract a resolution hint from a git clone CalledProcessError's stderr."""
    pass


# Pattern-based error hints for remote storage failures
_REMOTE_STORAGE_ERROR_HINTS: list[tuple[str, str]] = [
    (
        "NoSuchBucket",
        "Hint: Verify the bucket name and region.",
    ),
    (
        "AccessDenied",
        "Hint: Check your storage permissions and credentials.",
    ),
    (
        "403",
        "Hint: Check your storage permissions and credentials.",
    ),
    (
        "NoSuchKey",
        "Hint: Verify the storage path exists.",
    ),
    (
        "ConnectionError",
        "Hint: Check network connectivity and the storage endpoint URL.",
    ),
    (
        "EndpointConnectionError",
        "Hint: Check network connectivity and the storage endpoint URL.",
    ),
    (
        "ConnectionRefusedError",
        "Hint: Check network connectivity and the storage endpoint URL.",
    ),
]


def _get_remote_storage_error_hint(exc: Exception) -> str | None:
    """Extract a resolution hint from a remote storage exception."""
    pass


def _format_token_from_credentials(
    netloc: str,
    credentials: dict[str, Any] | GitCredentials,
    block: Block | None = None,
) -> str:
    """
    Formats the credentials block for the git provider.

    If the block implements _GitCredentialsFormatter protocol, delegates to it.
    Otherwise, uses generic formatting for plain dict credentials.

    Args:
        netloc: The network location (hostname) of the git repository
        credentials: Dictionary containing credential information
        block: Optional Block object that may implement the formatter protocol
    """
    pass
