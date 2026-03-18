from __future__ import annotations

from contextlib import asynccontextmanager
from pathlib import Path
from typing import AsyncGenerator, Optional

try:
    import redis
    import redis.asyncio as aioredis
except ImportError:
    raise ImportError(
        "`redis-py` must be installed to use the `RedisStorageContainer` block. "
        "You can install it with `pip install redis>=5.0.1`"
    )

from pydantic import Field, HttpUrl
from pydantic.types import SecretStr
from typing_extensions import Self

from prefect._internal.compatibility.async_dispatch import async_dispatch
from prefect.filesystems import WritableFileSystem


class RedisStorageContainer(WritableFileSystem):
    """
    Block used to interact with Redis as a filesystem

    Attributes:
        host (str): The value to store.
        port (int): The value to store.
        db (int): The value to store.
        username (str): The value to store.
        password (str): The value to store.
        connection_string (str): The value to store.

    Example:
        Create a new block from hostname, username and password:
        ```python
        from prefect.blocks.redis import RedisStorageContainer

        block = RedisStorageContainer.from_host(
            host="myredishost.com", username="redis", password="SuperSecret")
        block.save("BLOCK_NAME")
        ```

        Create a new block from a connection string
        ```python
        from prefect.blocks.redis import RedisStorageContainer
        block = RedisStorageContainer.from_url(""redis://redis:SuperSecret@myredishost.com:6379")
        block.save("BLOCK_NAME")
        ```
    """

    _logo_url = HttpUrl(
        "https://cdn.sanity.io/images/3ugk85nk/production/dfb02cfce09ce3ca88fea097659a83554dd7a850-596x512.png"
    )

    host: Optional[str] = Field(default=None, description="Redis hostname")
    port: int = Field(default=6379, description="Redis port")
    db: int = Field(default=0, description="Redis DB index")
    username: Optional[SecretStr] = Field(default=None, description="Redis username")
    password: Optional[SecretStr] = Field(default=None, description="Redis password")
    connection_string: Optional[SecretStr] = Field(
        default=None, description="Redis connection string"
    )

    def block_initialization(self) -> None:
        pass

    async def aread_path(self, path: Path | str) -> Optional[bytes]:
        """Read the redis content at `path`

        Args:
            path: Redis key to read from

        Returns:
            Contents at key as bytes, or None if key does not exist
        """
        pass

    @async_dispatch(aread_path)
    def read_path(self, path: Path | str) -> Optional[bytes]:
        """Read the redis content at `path`

        Args:
            path: Redis key to read from

        Returns:
            Contents at key as bytes, or None if key does not exist
        """
        pass

    async def awrite_path(self, path: Path | str, content: bytes) -> bool:
        """Write `content` to the redis at `path`

        Args:
            path: Redis key to write to
            content: Binary object to write

        Returns:
            True if the key was set successfully
        """
        pass

    @async_dispatch(awrite_path)
    def write_path(self, path: Path | str, content: bytes) -> bool:
        """Write `content` to the redis at `path`

        Args:
            path: Redis key to write to
            content: Binary object to write

        Returns:
            True if the key was set successfully
        """
        pass

    @asynccontextmanager
    async def _client(self) -> AsyncGenerator[aioredis.Redis, None]:
        pass

    @classmethod
    def from_host(
        cls,
        host: str,
        port: int = 6379,
        db: int = 0,
        username: None | str | SecretStr = None,
        password: None | str | SecretStr = None,
    ) -> Self:
        """Create block from hostname, username and password

        Args:
            host: Redis hostname
            username: Redis username
            password: Redis password
            port: Redis port

        Returns:
            `RedisStorageContainer` instance
        """
        pass

    @classmethod
    def from_connection_string(cls, connection_string: str | SecretStr) -> Self:
        """Create block from a Redis connection string

        Supports the following URL schemes:
        - `redis://` creates a TCP socket connection
        - `rediss://` creates a SSL wrapped TCP socket connection
        - `unix://` creates a Unix Domain Socket connection

        See [Redis docs](https://redis.readthedocs.io/en/stable/examples
        /connection_examples.html#Connecting-to-Redis-instances-by-specifying-a-URL
        -scheme.) for more info.

        Args:
            connection_string: Redis connection string

        Returns:
            `RedisStorageContainer` instance
        """
        pass
