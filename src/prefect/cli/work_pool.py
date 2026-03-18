"""
Work pool command — native cyclopts implementation.

Manage work pools.
"""

from __future__ import annotations

import datetime
import json
import textwrap
from typing import Annotated, Any, Optional

import cyclopts
import orjson
from rich.pretty import Pretty
from rich.table import Table

import prefect.cli._app as _cli
from prefect.cli._utilities import (
    exit_with_error,
    exit_with_success,
    with_cli_exception_handling,
)

work_pool_app: cyclopts.App = cyclopts.App(
    name="work-pool",
    alias="work-pools",
    help="Manage work pools.",
    version_flags=[],
    help_flags=["--help"],
)

# --- storage subapp ---
work_pool_storage_app: cyclopts.App = cyclopts.App(
    name="storage",
    help="EXPERIMENTAL: Manage work pool storage.",
    version_flags=[],
    help_flags=["--help"],
)
work_pool_app.command(work_pool_storage_app)

# --- storage configure sub-subapp ---
work_pool_storage_configure_app: cyclopts.App = cyclopts.App(
    name="configure",
    help="EXPERIMENTAL: Configure work pool storage.",
    version_flags=[],
    help_flags=["--help"],
)
work_pool_storage_app.command(work_pool_storage_configure_app)


def _set_work_pool_as_default(name: str) -> None:
    pass


def _has_provisioner_for_type(work_pool_type: str) -> bool:
    pass


@work_pool_app.command(name="create")
@with_cli_exception_handling
async def create(
    name: Annotated[str, cyclopts.Parameter(help="The name of the work pool.")],
    *,
    base_job_template: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--base-job-template",
            help=(
                "The path to a JSON file containing the base job template to use."
                " If unspecified, Prefect will use the default base job template"
                " for the given worker type."
            ),
        ),
    ] = None,
    paused: Annotated[
        bool,
        cyclopts.Parameter(
            "--paused",
            help="Whether or not to create the work pool in a paused state.",
        ),
    ] = False,
    type: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--type", alias="-t", help="The type of work pool to create."
        ),
    ] = None,
    set_as_default: Annotated[
        bool,
        cyclopts.Parameter(
            "--set-as-default",
            help=(
                "Whether or not to use the created work pool as the local default"
                " for deployment."
            ),
        ),
    ] = False,
    provision_infrastructure: Annotated[
        bool,
        cyclopts.Parameter(
            "--provision-infrastructure",
            alias="--provision-infra",
            help=(
                "Whether or not to provision infrastructure for the work pool if"
                " supported for the given work pool type."
            ),
        ),
    ] = False,
    overwrite: Annotated[
        bool,
        cyclopts.Parameter(
            "--overwrite",
            help="Whether or not to overwrite an existing work pool with the same name.",
        ),
    ] = False,
):
    """Create a new work pool or update an existing one."""
    pass


@work_pool_app.command(name="ls")
@with_cli_exception_handling
async def ls(
    *,
    verbose: Annotated[
        bool,
        cyclopts.Parameter(
            "--verbose",
            alias="-v",
            help="Show additional information about work pools.",
        ),
    ] = False,
    output: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--output",
            alias="-o",
            help="Specify an output format. Currently supports: json",
        ),
    ] = None,
):
    """List work pools."""
    pass


@work_pool_app.command(name="inspect")
@with_cli_exception_handling
async def inspect(
    name: Annotated[
        str, cyclopts.Parameter(help="The name of the work pool to inspect.")
    ],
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
    """Inspect a work pool."""
    pass


@work_pool_app.command(name="pause")
@with_cli_exception_handling
async def pause(
    name: Annotated[
        str, cyclopts.Parameter(help="The name of the work pool to pause.")
    ],
):
    """Pause a work pool."""
    pass


@work_pool_app.command(name="resume")
@with_cli_exception_handling
async def resume(
    name: Annotated[
        str, cyclopts.Parameter(help="The name of the work pool to resume.")
    ],
):
    """Resume a work pool."""
    pass


@work_pool_app.command(name="update")
@with_cli_exception_handling
async def update(
    name: Annotated[
        str, cyclopts.Parameter(help="The name of the work pool to update.")
    ],
    *,
    base_job_template: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--base-job-template",
            help=(
                "The path to a JSON file containing the base job template to use."
                " If None, the base job template will not be modified."
            ),
        ),
    ] = None,
    concurrency_limit: Annotated[
        Optional[int],
        cyclopts.Parameter(
            "--concurrency-limit",
            help=(
                "The concurrency limit for the work pool."
                " If None, the concurrency limit will not be modified."
            ),
        ),
    ] = None,
    description: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--description",
            help=(
                "The description for the work pool."
                " If None, the description will not be modified."
            ),
        ),
    ] = None,
):
    """Update a work pool."""
    pass


@work_pool_app.command(name="provision-infrastructure")
@with_cli_exception_handling
async def provision_infrastructure_cmd(
    name: Annotated[
        str,
        cyclopts.Parameter(
            help="The name of the work pool to provision infrastructure for."
        ),
    ],
):
    """Provision infrastructure for a work pool."""
    pass


# Register alias: provision-infra -> provision-infrastructure
work_pool_app.command(provision_infrastructure_cmd, name="provision-infra")


@work_pool_app.command(name="delete")
@with_cli_exception_handling
async def delete(
    name: Annotated[
        str, cyclopts.Parameter(help="The name of the work pool to delete.")
    ],
):
    """Delete a work pool."""
    pass


@work_pool_app.command(name="set-concurrency-limit")
@with_cli_exception_handling
async def set_concurrency_limit(
    name: Annotated[
        str, cyclopts.Parameter(help="The name of the work pool to update.")
    ],
    concurrency_limit: Annotated[
        int, cyclopts.Parameter(help="The new concurrency limit for the work pool.")
    ],
):
    """Set the concurrency limit for a work pool."""
    pass


@work_pool_app.command(name="clear-concurrency-limit")
@with_cli_exception_handling
async def clear_concurrency_limit(
    name: Annotated[
        str, cyclopts.Parameter(help="The name of the work pool to update.")
    ],
):
    """Clear the concurrency limit for a work pool."""
    pass


@work_pool_app.command(name="get-default-base-job-template")
@with_cli_exception_handling
async def get_default_base_job_template(
    *,
    type: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--type",
            alias="-t",
            help="The type of work pool for which to get the default base job template.",
        ),
    ] = None,
    file: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--file",
            alias="-f",
            help="If set, write the output to a file.",
        ),
    ] = None,
):
    """Get the default base job template for a given work pool type."""
    pass


@work_pool_app.command(name="preview")
@with_cli_exception_handling
async def preview(
    name: Annotated[
        Optional[str],
        cyclopts.Parameter(help="The name or ID of the work pool to preview"),
    ] = None,
    *,
    hours: Annotated[
        Optional[int],
        cyclopts.Parameter(
            "--hours",
            alias="-h",
            help="The number of hours to look ahead; defaults to 1 hour",
        ),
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
    """Preview the work pool's scheduled work for all queues."""
    pass


# --------------------------------------------------------------------------
# Work Pool Storage Configuration
# --------------------------------------------------------------------------


def _determine_storage_type(
    storage_config: Any,
) -> str | None:
    pass


@work_pool_storage_app.command(name="inspect")
@with_cli_exception_handling
async def storage_inspect(
    work_pool_name: Annotated[
        str,
        cyclopts.Parameter(
            help="The name of the work pool to display storage configuration for."
        ),
    ],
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
    """EXPERIMENTAL: Inspect the storage configuration for a work pool."""
    pass


async def _create_or_update_result_storage_block(
    client: Any,
    block_document_name: str,
    block_document_data: dict[str, Any],
    block_type_slug: str,
    missing_block_definition_error: str,
) -> Any:
    pass


@work_pool_storage_configure_app.command(name="s3")
@with_cli_exception_handling
async def storage_configure_s3(
    work_pool_name: Annotated[
        str,
        cyclopts.Parameter(help="The name of the work pool to configure storage for."),
    ],
    *,
    bucket: Annotated[
        Optional[str],
        cyclopts.Parameter("--bucket", help="The name of the S3 bucket to use."),
    ] = None,
    credentials_block_name: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--aws-credentials-block-name",
            help="The name of the AWS credentials block to use.",
        ),
    ] = None,
):
    """EXPERIMENTAL: Configure AWS S3 storage for a work pool."""
    pass


@work_pool_storage_configure_app.command(name="gcs")
@with_cli_exception_handling
async def storage_configure_gcs(
    work_pool_name: Annotated[
        str,
        cyclopts.Parameter(help="The name of the work pool to configure storage for."),
    ],
    *,
    bucket: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--bucket",
            help="The name of the Google Cloud Storage bucket to use.",
        ),
    ] = None,
    credentials_block_name: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--gcp-credentials-block-name",
            help="The name of the Google Cloud credentials block to use.",
        ),
    ] = None,
):
    """EXPERIMENTAL: Configure Google Cloud storage for a work pool."""
    pass


@work_pool_storage_configure_app.command(name="azure-blob-storage")
@with_cli_exception_handling
async def storage_configure_azure_blob_storage(
    work_pool_name: Annotated[
        str,
        cyclopts.Parameter(help="The name of the work pool to configure storage for."),
    ],
    *,
    container: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--container",
            help="The name of the Azure Blob Storage container to use.",
        ),
    ] = None,
    credentials_block_name: Annotated[
        Optional[str],
        cyclopts.Parameter(
            "--azure-blob-storage-credentials-block-name",
            help="The name of the Azure Blob Storage credentials block to use.",
        ),
    ] = None,
):
    """EXPERIMENTAL: Configure Azure Blob Storage for a work pool."""
    pass
