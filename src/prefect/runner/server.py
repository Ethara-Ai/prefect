from __future__ import annotations

import uuid
from typing import TYPE_CHECKING, Any, Callable, Optional

import uvicorn
from fastapi import APIRouter, FastAPI, status
from fastapi.responses import JSONResponse
from typing_extensions import Literal

from prefect.logging import get_logger
from prefect.settings import (
    PREFECT_RUNNER_POLL_FREQUENCY,
    PREFECT_RUNNER_SERVER_HOST,
    PREFECT_RUNNER_SERVER_LOG_LEVEL,
    PREFECT_RUNNER_SERVER_MISSED_POLLS_TOLERANCE,
    PREFECT_RUNNER_SERVER_PORT,
)
from prefect.types._datetime import now as now_fn
from prefect.utilities.asyncutils import run_coro_as_sync

if TYPE_CHECKING:
    import logging

    from prefect.runner import Runner

from pydantic import BaseModel

logger: "logging.Logger" = get_logger("runner.webserver")

RunnableEndpoint = Literal["deployment", "flow", "task"]


class RunnerGenericFlowRunRequest(BaseModel):
    entrypoint: str
    parameters: Optional[dict[str, Any]] = None
    parent_task_run_id: Optional[uuid.UUID] = None


def perform_health_check(
    runner: "Runner", delay_threshold: int | None = None
) -> Callable[..., JSONResponse]:
    pass


def run_count(runner: "Runner") -> Callable[..., int]:
    pass


def shutdown(runner: "Runner") -> Callable[..., JSONResponse]:
    pass


async def build_server(runner: "Runner") -> FastAPI:
    """
    Build a FastAPI server for a runner.

    Args:
        runner: the runner this server interacts with and monitors
    """
    pass


def start_webserver(runner: "Runner", log_level: str | None = None) -> None:
    """
    Run a FastAPI server for a runner.

    Args:
        runner: the runner this server interacts with and monitors
        log_level: the log level to use for the server
    """
    pass
