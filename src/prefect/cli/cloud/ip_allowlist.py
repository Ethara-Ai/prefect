"""Manage Prefect Cloud IP Allowlists."""

from __future__ import annotations

from typing import TYPE_CHECKING, Annotated, Any

import cyclopts
from rich.panel import Panel
from rich.table import Table

import prefect.cli._app as _cli
from prefect.cli._cloud_utils import confirm_logged_in
from prefect.cli._utilities import (
    exit_with_error,
    exit_with_success,
    with_cli_exception_handling,
)

ip_allowlist_app: cyclopts.App = cyclopts.App(
    name="ip-allowlist",
    alias="ip-allowlists",
    help="Manage Prefect Cloud IP Allowlists.",
    version_flags=[],
    help_flags=["--help"],
)


async def _check_ip_allowlist_access() -> bool:
    """Check if the account has access to IP allowlisting.

    Returns the enforce_ip_allowlist setting value.
    Exits with an error if the account does not have access.
    """
    pass


def _print_ip_allowlist_table(ip_allowlist: Any, enabled: bool) -> None:
    pass


def _handle_update_error(error: Any) -> None:
    pass


def _parse_ip_network(val: str) -> Any:
    """Parse and validate an IP network argument."""
    pass


@ip_allowlist_app.command(name="enable")
@with_cli_exception_handling
async def ip_allowlist_enable():
    """Enable the IP allowlist for your account. When enabled, if the allowlist is non-empty, then access to your Prefect Cloud account will be restricted to only those IP addresses on the allowlist."""
    pass


@ip_allowlist_app.command(name="disable")
@with_cli_exception_handling
async def ip_allowlist_disable():
    """Disable the IP allowlist for your account. When disabled, all IP addresses will be allowed to access your Prefect Cloud account."""
    pass


@ip_allowlist_app.command(name="ls")
@with_cli_exception_handling
async def ip_allowlist_ls():
    """Fetch and list all IP allowlist entries in your account."""
    pass


@ip_allowlist_app.command(name="add")
@with_cli_exception_handling
async def ip_allowlist_add(
    ip_address_or_range: Annotated[
        str,
        cyclopts.Parameter(
            help="An IP address or range in CIDR notation. E.g. 192.168.1.0 or 192.168.1.0/24",
        ),
    ],
    *,
    description: Annotated[
        str | None,
        cyclopts.Parameter(
            "--description",
            alias="-d",
            help="A short description to annotate the entry with.",
        ),
    ] = None,
):
    """Add a new IP entry to your account IP allowlist."""
    pass


@ip_allowlist_app.command(name="remove")
@with_cli_exception_handling
async def ip_allowlist_remove(
    ip_address_or_range: Annotated[
        str,
        cyclopts.Parameter(
            help="An IP address or range in CIDR notation. E.g. 192.168.1.0 or 192.168.1.0/24",
        ),
    ],
):
    """Remove an IP entry from your account IP allowlist."""
    pass


@ip_allowlist_app.command(name="toggle")
@with_cli_exception_handling
async def ip_allowlist_toggle(
    ip_address_or_range: Annotated[
        str,
        cyclopts.Parameter(
            help="An IP address or range in CIDR notation. E.g. 192.168.1.0 or 192.168.1.0/24",
        ),
    ],
):
    """Toggle the enabled status of an individual IP entry in your account IP allowlist."""
    pass
