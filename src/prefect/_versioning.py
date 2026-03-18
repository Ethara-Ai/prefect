from __future__ import annotations

import os
from enum import Enum
from typing import Any, Callable, Coroutine, Dict, Literal, Optional
from urllib.parse import urlparse

from anyio import run_process
from pydantic import Field

from prefect.client.schemas.objects import VersionInfo


async def get_commit_message_first_line() -> str:
    pass


class SimpleVersionInfo(VersionInfo):
    type: Literal["prefect:simple"] = "prefect:simple"
    version: str = Field(default="")
    branch: Optional[str] = Field(default=None)
    url: Optional[str] = Field(default=None)


class GithubVersionInfo(VersionInfo):
    type: Literal["vcs:github"] = "vcs:github"
    version: str
    commit_sha: str
    message: str
    branch: str
    repository: str
    url: str


class GitlabVersionInfo(VersionInfo):
    type: Literal["vcs:gitlab"] = "vcs:gitlab"
    version: str
    commit_sha: str
    message: str
    branch: str
    repository: str
    url: str


class BitbucketVersionInfo(VersionInfo):
    type: Literal["vcs:bitbucket"] = "vcs:bitbucket"
    version: str
    commit_sha: str
    message: str
    branch: str
    repository: str
    url: str


class AzureDevopsVersionInfo(VersionInfo):
    type: Literal["vcs:azuredevops"] = "vcs:azuredevops"
    version: str
    commit_sha: str
    message: str
    branch: str
    repository: str
    url: str


class GitVersionInfo(VersionInfo):
    type: Literal["vcs:git"] = "vcs:git"
    version: str
    commit_sha: str
    message: str
    branch: str
    repository: str
    url: str


async def get_github_version_info(
    commit_sha: Optional[str] = None,
    message: Optional[str] = None,
    branch: Optional[str] = None,
    repository: Optional[str] = None,
    url: Optional[str] = None,
) -> GithubVersionInfo:
    """Create a GithubVersionInfo object from provided values or environment variables.

    Args:
        commit_sha: The commit SHA, falls back to GITHUB_SHA env var
        message: The commit message, falls back to git log -1 --pretty=%B
        branch: The git branch, falls back to GITHUB_REF_NAME env var
        repository: The repository name, falls back to GITHUB_REPOSITORY env var
        url: The repository URL, constructed from GITHUB_SERVER_URL/GITHUB_REPOSITORY/tree/GITHUB_SHA if not provided

    Returns:
        A GithubVersionInfo

    Raises:
        ValueError: If any required fields cannot be determined
    """
    pass


async def get_gitlab_version_info(
    commit_sha: Optional[str] = None,
    message: Optional[str] = None,
    branch: Optional[str] = None,
    repository: Optional[str] = None,
    url: Optional[str] = None,
) -> GitlabVersionInfo:
    """Create a GitlabVersionInfo object from provided values or environment variables.

    Args:
        commit_sha: The commit SHA, falls back to CI_COMMIT_SHA env var
        message: The commit message, falls back to git log -1 --pretty=%B
        branch: The git branch, falls back to CI_COMMIT_REF_NAME env var
        repository: The repository name, falls back to CI_PROJECT_NAME env var
        url: The repository URL, constructed from CI_PROJECT_URL/-/tree/CI_COMMIT_SHA if not provided

    Returns:
        A GitlabVersionInfo

    Raises:
        ValueError: If any required fields cannot be determined
    """
    pass


async def get_bitbucket_version_info(
    commit_sha: Optional[str] = None,
    message: Optional[str] = None,
    branch: Optional[str] = None,
    repository: Optional[str] = None,
    url: Optional[str] = None,
) -> BitbucketVersionInfo:
    """Create a BitbucketVersionInfo object from provided values or environment variables.

    Args:
        commit_sha: The commit SHA, falls back to BITBUCKET_COMMIT env var
        message: The commit message, falls back to git log -1 --pretty=%B
        branch: The git branch, falls back to BITBUCKET_BRANCH env var
        repository: The repository name, falls back to BITBUCKET_REPO_SLUG env var
        url: The repository URL, constructed from BITBUCKET_GIT_HTTP_ORIGIN/BITBUCKET_REPO_SLUG/src/BITBUCKET_COMMIT if not provided

    Returns:
        A BitbucketVersionInfo

    Raises:
        ValueError: If any required fields cannot be determined
    """
    pass


async def get_azuredevops_version_info(
    commit_sha: Optional[str] = None,
    message: Optional[str] = None,
    branch: Optional[str] = None,
    repository: Optional[str] = None,
    url: Optional[str] = None,
) -> AzureDevopsVersionInfo:
    """Create an AzureDevopsVersionInfo object from provided values or environment variables.

    Args:
        commit_sha: The commit SHA, falls back to BUILD_SOURCEVERSION env var
        message: The commit message, falls back to git log -1 --pretty=%B
        branch: The git branch, falls back to BUILD_SOURCEBRANCHNAME env var
        repository: The repository name, falls back to BUILD_REPOSITORY_NAME env var
        url: The repository URL, constructed from BUILD_REPOSITORY_URI?version=GCBUILD_SOURCEVERSION if not provided

    Returns:
        An AzureDevopsVersionInfo

    Raises:
        ValueError: If any required fields cannot be determined
    """
    pass


async def get_git_version_info(
    commit_sha: Optional[str] = None,
    message: Optional[str] = None,
    branch: Optional[str] = None,
    url: Optional[str] = None,
    repository: Optional[str] = None,
) -> GitVersionInfo:
    pass


class VersionType(str, Enum):
    SIMPLE = "prefect:simple"
    GITHUB = "vcs:github"
    GITLAB = "vcs:gitlab"
    BITBUCKET = "vcs:bitbucket"
    AZUREDEVOPS = "vcs:azuredevops"
    GIT = "vcs:git"


async def get_inferred_version_info(
    version_type: Optional[str] = None,
) -> VersionInfo | None:
    """
    Attempts to infer version information from the environment.

    Args:
        version_type: Optional type of version info to get. If provided, only that
                     type will be attempted.

    Returns:
        VersionInfo: The inferred version information

    Raises:
        ValueError: If unable to infer version info from any source
    """
    pass
