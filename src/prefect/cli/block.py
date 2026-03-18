"""
Block command — native cyclopts implementation.

Manage blocks and block types.
"""

from __future__ import annotations

import inspect
from importlib import import_module
from pathlib import Path
from types import ModuleType
from typing import TYPE_CHECKING, Annotated, Any, Optional
from uuid import UUID

import cyclopts
import orjson
import yaml
from rich.table import Table

import prefect.cli._app as _cli
from prefect.cli._utilities import (
    exit_with_error,
    exit_with_success,
    with_cli_exception_handling,
)

if TYPE_CHECKING:
    from prefect.client.schemas.objects import BlockDocument, BlockType

block_app: cyclopts.App = cyclopts.App(
    name="block",
    alias="blocks",
    help="Manage blocks.",
    version_flags=[],
    help_flags=["--help"],
)

block_type_app: cyclopts.App = cyclopts.App(
    name="type",
    alias="types",
    help="Inspect and delete block types.",
    version_flags=[],
    help_flags=["--help"],
)
block_app.command(block_type_app)


def _display_block(block_document: BlockDocument) -> Table:
    pass


def _display_block_type(block_type: BlockType) -> Table:
    pass


def _display_block_schema_properties(block_schema_fields: dict[str, Any]) -> Table:
    pass


def _display_block_schema_extra_definitions(
    block_schema_definitions: dict[str, Any],
) -> Table:
    pass


async def _register_blocks_in_module(module: ModuleType) -> list[type]:
    pass


def _build_registered_blocks_table(registered_blocks: list[type]) -> Table:
    pass


@block_app.command(name="register")
@with_cli_exception_handling
async def register(
    *,
    module_name: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--module",
            alias="-m",
            help="Python module containing block types to be registered",
        ),
    ] = None,
    file_path: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--file",
            alias="-f",
            help="Path to .py file containing block types to be registered",
        ),
    ] = None,
):
    """Register blocks types within a module or file.

    This makes the blocks available for configuration via the UI.
    If a block type has already been registered, its registration will be updated to
    match the block's current definition.
    """
    pass


@block_app.command(name="ls")
@with_cli_exception_handling
async def block_ls(
    *,
    output: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--output",
            alias="-o",
            help="Specify an output format. Currently supports: json",
        ),
    ] = None,
):
    """View all configured blocks."""
    pass


@block_app.command(name="delete")
@with_cli_exception_handling
async def block_delete(
    slug: Annotated[
        Optional[str],
        cyclopts.Parameter(
            help="A block slug. Formatted as '<BLOCK_TYPE_SLUG>/<BLOCK_NAME>'"
        ),
    ] = None,
    *,
    block_id: Annotated[
        Optional[UUID],
        cyclopts.Parameter("--id", help="A block id."),
    ] = None,
):
    """Delete a configured block."""
    pass


@block_app.command(name="create")
@with_cli_exception_handling
async def block_create(
    block_type_slug: Annotated[
        str,
        cyclopts.Parameter(
            help="A block type slug. View available types with: prefect block type ls",
            show_default=False,
        ),
    ],
):
    """Generate a link to the Prefect UI to create a block."""
    pass


@block_app.command(name="inspect")
@with_cli_exception_handling
async def block_inspect(
    slug: Annotated[
        Optional[str],
        cyclopts.Parameter(help="A Block slug: <BLOCK_TYPE_SLUG>/<BLOCK_NAME>"),
    ] = None,
    *,
    block_id: Annotated[
        Optional[UUID],
        cyclopts.Parameter("--id", help="A Block id to search for if no slug is given"),
    ] = None,
    output: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--output",
            alias="-o",
            help="Specify an output format. Currently supports: json",
        ),
    ] = None,
):
    """Displays details about a configured block."""
    pass


# =========================================================================
# Block Type subcommands
# =========================================================================


@block_type_app.command(name="ls")
@with_cli_exception_handling
async def list_types(
    *,
    output: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--output",
            alias="-o",
            help="Specify an output format. Currently supports: json",
        ),
    ] = None,
):
    """List all block types."""
    pass


@block_type_app.command(name="inspect")
@with_cli_exception_handling
async def blocktype_inspect(
    slug: Annotated[str, cyclopts.Parameter(help="A block type slug")],
    *,
    output: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--output",
            alias="-o",
            help="Specify an output format. Currently supports: json",
        ),
    ] = None,
):
    """Display details about a block type."""
    pass


@block_type_app.command(name="delete")
@with_cli_exception_handling
async def blocktype_delete(
    slug: Annotated[str, cyclopts.Parameter(help="A Block type slug")],
):
    """Delete an unprotected Block Type."""
    pass
