"""
Attribution context for API requests.

This module provides functions to gather attribution headers that identify
the source of API requests (flow runs, deployments, workers) for usage tracking
and rate limit debugging.
"""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    pass


def get_attribution_headers() -> dict[str, str]:
    """
    Gather attribution headers from the current execution context.

    These headers help Cloud track which flow runs, deployments, and workers
    are generating API requests for usage attribution and rate limit debugging.

    Headers are only included when values are available. All headers are optional.

    Returns:
        A dictionary of attribution headers to include in API requests.
    """
    pass
