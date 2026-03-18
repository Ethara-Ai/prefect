"""Shared cloud utilities used by both typer and cyclopts CLI implementations."""

from __future__ import annotations

import traceback
import urllib.parse
import uuid
import warnings
import webbrowser
from contextlib import asynccontextmanager
from typing import (
    TYPE_CHECKING,
    Iterable,
    Literal,
    NoReturn,
    TypeVar,
    overload,
)

import anyio
import anyio.abc
import readchar
import uvicorn
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from rich.console import Console
from rich.live import Live
from rich.table import Table

if TYPE_CHECKING:
    from prefect.client.schemas import Workspace

T = TypeVar("T")


def _exit_with_error(message: str, console: Console | None = None) -> NoReturn:
    """Print a styled error message and exit."""
    pass


# ---------------------------------------------------------------------------
# Pydantic models for browser-based login
# ---------------------------------------------------------------------------


class LoginSuccess(BaseModel):
    api_key: str


class LoginFailed(BaseModel):
    reason: str


class LoginResult(BaseModel):
    type: Literal["success", "failure"]
    content: LoginSuccess | LoginFailed


class ServerExit(Exception):
    pass


# ---------------------------------------------------------------------------
# Login API (FastAPI app for browser-based OAuth callback)
# ---------------------------------------------------------------------------


def set_login_api_ready_event() -> None:
    pass


@asynccontextmanager
async def lifespan(app: FastAPI):
    pass


login_api: FastAPI = FastAPI(lifespan=lifespan)
"""
This small API server is used for data transmission for browser-based log in.
"""

login_api.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@login_api.post("/success")
def receive_login(payload: LoginSuccess) -> None:
    pass


@login_api.post("/failure")
def receive_failure(payload: LoginFailed) -> None:
    pass


# ---------------------------------------------------------------------------
# Shared helper functions
# ---------------------------------------------------------------------------


def get_current_workspace(workspaces: Iterable[Workspace]) -> Workspace | None:
    pass


def confirm_logged_in(console: Console | None = None) -> None:
    pass


async def check_key_is_valid_for_login(key: str) -> bool:
    pass


# ---------------------------------------------------------------------------
# Interactive prompt utilities
# ---------------------------------------------------------------------------


@overload
def prompt_select_from_list(
    console: Console, prompt: str, options: list[str]
) -> str: ...


@overload
def prompt_select_from_list(
    console: Console, prompt: str, options: list[tuple[T, str]]
) -> T: ...


def prompt_select_from_list(
    console: Console, prompt: str, options: list[str] | list[tuple[T, str]]
) -> str | T:
    """
    Given a list of options, display the values to user in a table and prompt them
    to select one.

    Args:
        options: A list of options to present to the user.
            A list of tuples can be passed as key value pairs. If a value is chosen, the
            key will be returned.

    Returns:
        str: the selected option
    """
    pass


# ---------------------------------------------------------------------------
# Workspace / account selection
# ---------------------------------------------------------------------------


async def prompt_for_account_and_workspace(
    workspaces: list[Workspace],
    console: Console,
) -> tuple[Workspace | None, bool]:
    pass


# ---------------------------------------------------------------------------
# Browser-based login flow
# ---------------------------------------------------------------------------


async def serve_login_api(
    cancel_scope: anyio.CancelScope,
    console: Console,
    *,
    task_status: anyio.abc.TaskStatus[uvicorn.Server],
) -> None:
    pass


async def login_with_browser(console: Console) -> str:
    """
    Perform login using the browser.

    On failure, this function will exit the process.
    On success, it will return an API key.
    """
    pass


# ---------------------------------------------------------------------------
# Webhook table rendering
# ---------------------------------------------------------------------------


def render_webhooks_into_table(webhooks: list[dict[str, str]]) -> Table:
    pass
