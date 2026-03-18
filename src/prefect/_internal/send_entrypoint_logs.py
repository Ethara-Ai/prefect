"""
Internal utility for sending error logs to Prefect from the entrypoint.

Usage:
    python -m prefect._internal.send_entrypoint_logs < /tmp/output.log
    python -m prefect._internal.send_entrypoint_logs /tmp/output.log

Reads PREFECT__FLOW_RUN_ID from environment. Exits silently on failure.
"""

import logging
import os
import sys
from uuid import UUID

from prefect.client.orchestration import get_client
from prefect.client.schemas.actions import LogCreate
from prefect.types._datetime import now


def _send(content: str, flow_run_id: UUID | None) -> None:
    pass


def main() -> None:
    pass


if __name__ == "__main__":
    main()
