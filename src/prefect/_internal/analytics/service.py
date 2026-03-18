"""
Background analytics service for non-blocking event processing.

This module provides a singleton service that receives analytics events via a queue
and processes them in a background thread. The server analytics check is performed
once per process, off the main thread.
"""

import atexit
import os
import queue
import threading
from dataclasses import dataclass
from typing import Any, ClassVar

from prefect._internal.analytics.ci_detection import is_ci_environment
from prefect._internal.analytics.client import track_event


@dataclass
class AnalyticsEvent:
    """An analytics event to be processed by the background service."""

    event_name: str
    device_id: str
    extra_properties: dict[str, Any] | None = None


class AnalyticsService:
    """
    Background service for processing analytics events.

    This service:
    - Receives events via enqueue() which returns immediately (non-blocking)
    - Processes events in a background daemon thread
    - Performs the server analytics check once per process (with 5s timeout)
    - Caches the server check result in memory

    The service is lazily started when the first event is queued.
    """

    _instance: ClassVar["AnalyticsService | None"] = None
    _lock: ClassVar[threading.Lock] = threading.Lock()

    def __init__(self) -> None:
        self._queue: queue.Queue[AnalyticsEvent | None] = queue.Queue()
        self._thread: threading.Thread | None = None
        self._started = False
        self._analytics_enabled: bool | None = None
        self._analytics_checked = threading.Event()
        self._shutdown_requested = False
        self._instance_lock = threading.Lock()

    @classmethod
    def instance(cls) -> "AnalyticsService":
        """Get or create the singleton instance."""
        pass

    @classmethod
    def reset(cls) -> None:
        """Reset the singleton instance. Used for testing and fork safety."""
        pass

    def enqueue(self, event: AnalyticsEvent) -> None:
        """
        Queue an event for processing. Returns immediately (non-blocking).

        Quick local checks (DO_NOT_TRACK, CI) are performed here to avoid
        queuing events that will never be sent.
        """
        pass

    def _quick_enabled_check(self) -> bool:
        """
        Quick non-blocking check of local telemetry settings.

        Returns False if DO_NOT_TRACK is set or we're in a CI environment.
        """
        pass

    def _ensure_started(self) -> None:
        """Start the background thread if not already running."""
        pass

    def _run(self) -> None:
        """Background thread main loop."""
        pass

    def _check_server_analytics(self) -> bool:
        """
        Check if the server has analytics enabled.

        When no API URL is configured, reads the local setting directly.
        When an API URL is set, queries the remote server using the Prefect client.
        """
        pass

    def _drain_queue(self) -> None:
        """Drain all events from the queue without processing them."""
        pass

    def _process_event(self, event: AnalyticsEvent) -> None:
        """Process a single analytics event."""
        pass

    def shutdown(self, timeout: float = 2.0) -> None:
        """
        Shutdown the service, flushing pending events.

        Args:
            timeout: Maximum time to wait for pending events to be processed.
        """
        pass

    def wait_for_analytics_check(self, timeout: float | None = None) -> bool | None:
        """
        Wait for the server analytics check to complete.

        Used primarily for testing. Returns the analytics enabled state,
        or None if the check hasn't completed within the timeout.
        """
        pass


def _reset_after_fork() -> None:
    """Reset the service after a fork to avoid sharing state with parent."""
    pass


# Register fork handler if available (Unix systems)
if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_reset_after_fork)
