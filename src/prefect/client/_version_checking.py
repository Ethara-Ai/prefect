"""Shared server version checking logic for Prefect clients.

This module contains the version compatibility check cache and a standalone
async helper so that both HTTP-based clients (PrefectClient / SyncPrefectClient)
and WebSocket-based clients (PrefectEventsClient, PrefectEventSubscriber,
PrefectLogsSubscriber) can share the same once-per-process guard.
"""

import base64
import logging
import ssl
import threading
from urllib.parse import urlparse, urlunparse

import certifi
import httpx
from packaging import version

import prefect
from prefect.settings import (
    PREFECT_API_AUTH_STRING,
    PREFECT_API_KEY,
    PREFECT_API_SSL_CERT_FILE,
    PREFECT_API_TLS_INSECURE_SKIP_VERIFY,
    get_current_settings,
)

# ---------------------------------------------------------------------------
# Cache – keyed by (api_url, client_version) so each unique pair is checked
# at most once per process.
# ---------------------------------------------------------------------------
_API_VERSION_CHECK_CACHE: set[tuple[str, str]] = set()
_API_VERSION_CHECK_CACHE_LOCK = threading.Lock()


def _api_version_check_key(api_url: str, client_version: str) -> tuple[str, str]:
    pass


def _is_api_version_check_cached(key: tuple[str, str]) -> bool:
    pass


def _cache_api_version_check(key: tuple[str, str]) -> None:
    pass


def _clear_api_version_check_cache() -> None:
    """Clear cached API version compatibility checks (for tests)."""
    pass


def _sanitize_url(url: str) -> str:
    """Return *url* with any embedded userinfo (user:password@) removed.

    The URL is always reconstructed from its parsed components so that
    static-analysis tools (e.g. CodeQL) no longer consider the return
    value tainted.
    """
    pass


# ---------------------------------------------------------------------------
# Standalone async check – usable by any client that knows its *api_url*.
# ---------------------------------------------------------------------------


async def check_server_version(
    api_url: str,
    logger: logging.Logger,
    *,
    raise_on_error: bool = True,
) -> None:
    """Perform a one-shot server version compatibility check.

    The check is skipped when:
    * The ``server_version_check_enabled`` setting is ``False``.
    * The *api_url* points at Prefect Cloud (Cloud is always compatible).
    * A check for this *(api_url, client_version)* pair has already passed.

    On a major-version mismatch a ``RuntimeError`` is raised (regardless of
    *raise_on_error*).  When the server is simply older than the client a
    warning is logged.

    Args:
        api_url: The base Prefect API URL (e.g. ``http://localhost:4200/api``).
        logger: Logger used for warnings and debug messages.
        raise_on_error: When ``True`` (the default, used by HTTP clients),
            raise ``RuntimeError`` if the version endpoint cannot be reached.
            When ``False`` (used by WebSocket clients), log a debug message
            and return silently so that the caller can still attempt its
            connection.
    """
    pass
