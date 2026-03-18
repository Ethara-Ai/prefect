from __future__ import annotations

import asyncio
import ssl
from typing import TYPE_CHECKING, Any, AsyncGenerator
from urllib.parse import urlsplit

import asyncpg  # type: ignore
from pydantic import SecretStr
from sqlalchemy.engine.url import make_url

if TYPE_CHECKING:
    from asyncpg import Connection

from prefect.logging import get_logger
from prefect.settings import get_current_settings

_logger = get_logger(__name__)


def _normalize_asyncpg_dsn_query_params(dsn_string: str) -> str:
    """
    Normalize connection query params into asyncpg/libpq-compatible forms.

    In particular, asyncpg parses the URI query string with ``parse_qs`` and keeps
    only the last value for duplicate keys. Normalize repeated multihost params
    like `host=...&host=...` into the documented comma-separated forms so
    asyncpg still sees the full host list. While rewriting, also rename the
    non-standard `ssl` query param to `sslmode`.
    """
    pass


async def get_pg_notify_connection() -> Connection | None:
    """
    Establishes and returns a raw asyncpg connection for LISTEN/NOTIFY.
    Returns None if not a PostgreSQL connection URL.
    """
    pass


async def pg_listen(
    connection: Connection, channel_name: str, heartbeat_interval: float = 5.0
) -> AsyncGenerator[str, None]:
    """
    Listens to a specific Postgres channel and yields payloads.
    Manages adding and removing the listener on the given connection.
    """
    pass
