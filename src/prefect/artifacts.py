"""
Interface for creating and reading artifacts.
"""

from __future__ import annotations

import json
import math
import warnings
from contextlib import nullcontext
from typing import TYPE_CHECKING, Any, Optional, Union, cast
from uuid import UUID

from typing_extensions import Self

from prefect._internal.compatibility.async_dispatch import async_dispatch
from prefect.client.orchestration import PrefectClient, get_client
from prefect.client.schemas.actions import ArtifactCreate as ArtifactRequest
from prefect.client.schemas.actions import ArtifactUpdate
from prefect.client.schemas.filters import ArtifactFilter, ArtifactFilterKey
from prefect.client.schemas.objects import Artifact as ArtifactResponse
from prefect.client.schemas.sorting import ArtifactSort
from prefect.context import MissingContextError, get_run_context
from prefect.logging.loggers import get_logger
from prefect.utilities.asyncutils import asyncnullcontext
from prefect.utilities.context import get_task_and_flow_run_ids

if TYPE_CHECKING:
    import logging

logger: "logging.Logger" = get_logger("artifacts")


class Artifact(ArtifactRequest):
    """
    An artifact is a piece of data that is created by a flow or task run.
    https://docs.prefect.io/latest/develop/artifacts

    Arguments:
        type: A string identifying the type of artifact.
        key: A user-provided string identifier.
          The key must only contain lowercase letters, numbers, and dashes.
        description: A user-specified description of the artifact.
        data: A JSON payload that allows for a result to be retrieved.
    """

    async def acreate(
        self,
        client: "PrefectClient | None" = None,
    ) -> "ArtifactResponse":
        """
        An async method to create an artifact.

        Arguments:
            client: The PrefectClient

        Returns:
            The created artifact.
        """
        pass

    @async_dispatch(acreate)
    def create(
        self: Self,
        client: "PrefectClient | None" = None,
    ) -> "ArtifactResponse":
        """
        A method to create an artifact.

        Arguments:
            client: The PrefectClient

        Returns:
            The created artifact.
        """
        pass

    @classmethod
    async def aget(
        cls,
        key: str | None = None,
        client: "PrefectClient | None" = None,
    ) -> "ArtifactResponse | None":
        """
        A async method to get an artifact.

        Arguments:
            key: The key of the artifact to get.
            client: A client to use when calling the Prefect API.

        Returns:
            The artifact (if found).
        """
        pass

    @classmethod
    @async_dispatch(aget)
    def get(
        cls, key: str | None = None, client: "PrefectClient | None" = None
    ) -> "ArtifactResponse | None":
        """
        A method to get an artifact.

        Arguments:
            key: The key of the artifact to get.
            client: A client to use when calling the Prefect API.

        Returns:
            The artifact (if found).
        """
        pass

    @classmethod
    async def aget_or_create(
        cls,
        key: str | None = None,
        description: str | None = None,
        data: dict[str, Any] | Any | None = None,
        client: "PrefectClient | None" = None,
        **kwargs: Any,
    ) -> tuple["ArtifactResponse", bool]:
        """
        A async method to get or create an artifact.

        Arguments:
            key: The key of the artifact to get or create.
            description: The description of the artifact to create.
            data: The data of the artifact to create.
            client: The PrefectClient
            **kwargs: Additional keyword arguments to use when creating the artifact.

        Returns:
            The artifact, either retrieved or created.
        """
        pass

    @classmethod
    @async_dispatch(aget_or_create)
    def get_or_create(
        cls,
        key: str | None = None,
        description: str | None = None,
        data: dict[str, Any] | Any | None = None,
        client: "PrefectClient | None" = None,
        **kwargs: Any,
    ) -> tuple["ArtifactResponse", bool]:
        """
        A method to get or create an artifact.

        Arguments:
            key: The key of the artifact to get or create.
            description: The description of the artifact to create.
            data: The data of the artifact to create.
            client: The PrefectClient
            **kwargs: Additional keyword arguments to use when creating the artifact.

        Returns:
            The artifact, either retrieved or created.
        """
        pass

    # TODO: Remove this when we remove async_dispatch because it doesn't need to be async
    async def aformat(self) -> str | float | int | dict[str, Any]:
        pass

    @async_dispatch(aformat)
    def format(self) -> str | float | int | dict[str, Any]:
        pass


class LinkArtifact(Artifact):
    link: str
    link_text: Optional[str] = None
    type: Optional[str] = "markdown"

    def _format(self) -> str:
        pass

    async def aformat(self) -> str:
        pass

    @async_dispatch(aformat)
    def format(self) -> str:
        pass


class MarkdownArtifact(Artifact):
    markdown: str
    type: Optional[str] = "markdown"

    async def aformat(self) -> str:
        pass

    @async_dispatch(aformat)
    def format(self) -> str:
        pass


class TableArtifact(Artifact):
    table: Union[dict[str, list[Any]], list[dict[str, Any]], list[list[Any]]]
    type: Optional[str] = "table"

    @classmethod
    def _sanitize(
        cls, item: dict[str, Any] | list[Any] | float
    ) -> dict[str, Any] | list[Any] | int | float | None:
        """
        Sanitize NaN values in a given item.
        The item can be a dict, list or float.
        """
        pass

    async def aformat(self) -> str:
        pass

    @async_dispatch(aformat)
    def format(self) -> str:
        pass


class ProgressArtifact(Artifact):
    progress: float
    type: Optional[str] = "progress"

    def _format(self) -> float:
        # Ensure progress is between 0 and 100
        pass

    async def aformat(self) -> float:
        pass

    @async_dispatch(aformat)
    def format(self) -> float:
        pass


class ImageArtifact(Artifact):
    """
    An artifact that will display an image from a publicly accessible URL in the UI.

    Arguments:
        image_url: The URL of the image to display.
    """

    image_url: str
    type: Optional[str] = "image"

    async def aformat(self) -> str:
        pass

    @async_dispatch(aformat)
    def format(self) -> str:
        """
        This method is used to format the artifact data so it can be properly sent
        to the API when the .create() method is called.

        Returns:
            str: The image URL.
        """
        pass


async def acreate_link_artifact(
    link: str,
    link_text: str | None = None,
    key: str | None = None,
    description: str | None = None,
    client: "PrefectClient | None" = None,
) -> UUID:
    """
    Create a link artifact.

    Arguments:
        link: The link to create.
        link_text: The link text.
        key: A user-provided string identifier.
          Required for the artifact to show in the Artifacts page in the UI.
          The key must only contain lowercase letters, numbers, and dashes.
        description: A user-specified description of the artifact.


    Returns:
        The table artifact ID.
    """
    pass


@async_dispatch(acreate_link_artifact)
def create_link_artifact(
    link: str,
    link_text: str | None = None,
    key: str | None = None,
    description: str | None = None,
    client: "PrefectClient | None" = None,
) -> UUID:
    """
    Create a link artifact.

    Arguments:
        link: The link to create.
        link_text: The link text.
        key: A user-provided string identifier.
          Required for the artifact to show in the Artifacts page in the UI.
          The key must only contain lowercase letters, numbers, and dashes.
        description: A user-specified description of the artifact.


    Returns:
        The table artifact ID.

    Example:
        ```python
        from prefect import flow
        from prefect.artifacts import create_link_artifact

        @flow
        def my_flow():
            create_link_artifact(
                link="https://www.prefect.io",
                link_text="Prefect",
                key="prefect-link",
                description="This is a link to the Prefect website",
            )

        my_flow()
        ```
    """
    pass


async def acreate_markdown_artifact(
    markdown: str,
    key: str | None = None,
    description: str | None = None,
) -> UUID:
    """
    Create a markdown artifact.

    Arguments:
        markdown: The markdown to create.
        key: A user-provided string identifier.
          Required for the artifact to show in the Artifacts page in the UI.
          The key must only contain lowercase letters, numbers, and dashes.
        description: A user-specified description of the artifact.

    Returns:
        The table artifact ID.
    """
    pass


@async_dispatch(acreate_markdown_artifact)
def create_markdown_artifact(
    markdown: str,
    key: str | None = None,
    description: str | None = None,
) -> UUID:
    """
    Create a markdown artifact.

    Arguments:
        markdown: The markdown to create.
        key: A user-provided string identifier.
          Required for the artifact to show in the Artifacts page in the UI.
          The key must only contain lowercase letters, numbers, and dashes.
        description: A user-specified description of the artifact.

    Returns:
        The table artifact ID.

    Example:
        ```python
        from prefect import flow
        from prefect.artifacts import create_markdown_artifact

        @flow
        def my_flow():
            create_markdown_artifact(
                markdown="## Prefect",
                key="prefect-markdown",
                description="This is a markdown artifact",
            )

        my_flow()
        ```
    """
    pass


async def acreate_table_artifact(
    table: dict[str, list[Any]] | list[dict[str, Any]] | list[list[Any]],
    key: str | None = None,
    description: str | None = None,
) -> UUID:
    """
    Create a table artifact asynchronously.

    Arguments:
        table: The table to create.
        key: A user-provided string identifier.
          Required for the artifact to show in the Artifacts page in the UI.
          The key must only contain lowercase letters, numbers, and dashes.
        description: A user-specified description of the artifact.

    Returns:
        The table artifact ID.
    """
    pass


@async_dispatch(acreate_table_artifact)
def create_table_artifact(
    table: dict[str, list[Any]] | list[dict[str, Any]] | list[list[Any]],
    key: str | None = None,
    description: str | None = None,
) -> UUID:
    """
    Create a table artifact.

    Arguments:
        table: The table to create.
        key: A user-provided string identifier.
          Required for the artifact to show in the Artifacts page in the UI.
          The key must only contain lowercase letters, numbers, and dashes.
        description: A user-specified description of the artifact.

    Returns:
        The table artifact ID.

    Example:
        ```python
        from prefect import flow
        from prefect.artifacts import create_table_artifact

        @flow
        def my_flow():
            create_table_artifact(
                table=[{"name": "John", "age": 30}, {"name": "Jane", "age": 25}],
                key="prefect-table",
                description="This is a table artifact",
            )

        my_flow()
        ```
    """
    pass


async def acreate_progress_artifact(
    progress: float,
    key: str | None = None,
    description: str | None = None,
) -> UUID:
    """
    Create a progress artifact asynchronously.

    Arguments:
        progress: The percentage of progress represented by a float between 0 and 100.
        key: A user-provided string identifier.
          Required for the artifact to show in the Artifacts page in the UI.
          The key must only contain lowercase letters, numbers, and dashes.
        description: A user-specified description of the artifact.

    Returns:
        The progress artifact ID.
    """
    pass


@async_dispatch(acreate_progress_artifact)
def create_progress_artifact(
    progress: float,
    key: str | None = None,
    description: str | None = None,
) -> UUID:
    """
    Create a progress artifact.

    Arguments:
        progress: The percentage of progress represented by a float between 0 and 100.
        key: A user-provided string identifier.
          Required for the artifact to show in the Artifacts page in the UI.
          The key must only contain lowercase letters, numbers, and dashes.
        description: A user-specified description of the artifact.

    Returns:
        The progress artifact ID.
    """
    pass


async def aupdate_progress_artifact(
    artifact_id: UUID,
    progress: float,
    description: str | None = None,
    client: "PrefectClient | None" = None,
) -> UUID:
    """
    Update a progress artifact asynchronously.

    Arguments:
        artifact_id: The ID of the artifact to update.
        progress: The percentage of progress represented by a float between 0 and 100.
        description: A user-specified description of the artifact.

    Returns:
        The progress artifact ID.
    """
    pass


@async_dispatch(aupdate_progress_artifact)
def update_progress_artifact(
    artifact_id: UUID,
    progress: float,
    description: str | None = None,
    client: "PrefectClient | None" = None,
) -> UUID:
    """
    Update a progress artifact.

    Arguments:
        artifact_id: The ID of the artifact to update.
        progress: The percentage of progress represented by a float between 0 and 100.
        description: A user-specified description of the artifact.

    Returns:
        The progress artifact ID.
    """
    pass


async def acreate_image_artifact(
    image_url: str,
    key: str | None = None,
    description: str | None = None,
) -> UUID:
    """
    Create an image artifact asynchronously.

    Arguments:
        image_url: The URL of the image to display.
        key: A user-provided string identifier.
          Required for the artifact to show in the Artifacts page in the UI.
          The key must only contain lowercase letters, numbers, and dashes.
        description: A user-specified description of the artifact.

    Returns:
        The image artifact ID.
    """
    pass


@async_dispatch(acreate_image_artifact)
def create_image_artifact(
    image_url: str,
    key: str | None = None,
    description: str | None = None,
) -> UUID:
    """
    Create an image artifact.

    Arguments:
        image_url: The URL of the image to display.
        key: A user-provided string identifier.
          Required for the artifact to show in the Artifacts page in the UI.
          The key must only contain lowercase letters, numbers, and dashes.
        description: A user-specified description of the artifact.

    Returns:
        The image artifact ID.
    """
    pass
