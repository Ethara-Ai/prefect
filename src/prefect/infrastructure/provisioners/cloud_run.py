import json
import shlex
import subprocess
import tempfile
from copy import deepcopy
from pathlib import Path
from textwrap import dedent
from typing import TYPE_CHECKING, Any, Dict, Optional
from uuid import UUID

from anyio import run_process
from rich.console import Console
from rich.panel import Panel
from rich.pretty import Pretty
from rich.progress import Progress, SpinnerColumn, TextColumn
from rich.prompt import Confirm
from rich.syntax import Syntax

from prefect.client.orchestration import ServerType
from prefect.client.schemas.actions import BlockDocumentCreate
from prefect.client.utilities import inject_client
from prefect.exceptions import ObjectAlreadyExists
from prefect.settings import (
    PREFECT_DEBUG_MODE,
    PREFECT_DEFAULT_DOCKER_BUILD_NAMESPACE,
    update_current_profile,
)

if TYPE_CHECKING:
    from prefect.client.orchestration import PrefectClient


class CloudRunPushProvisioner:
    def __init__(self):
        self._console: Console = Console()
        self._project = None
        self._region = None
        self._service_account_name = "prefect-cloud-run"
        self._credentials_block_name = None
        self._image_repository_name = "prefect-images"

    @property
    def console(self) -> Console:
        pass

    @console.setter
    def console(self, value: Console) -> None:
        pass

    async def _run_command(self, command: str, *args: Any, **kwargs: Any) -> str:
        pass

    async def _verify_gcloud_ready(self):
        pass

    async def _get_project(self):
        pass

    async def _get_default_region(self):
        pass

    async def _enable_cloud_run_api(self):
        pass

    async def _create_service_account(self):
        pass

    async def _create_service_account_key(self):
        pass

    async def _assign_roles(self):
        pass

    async def _enable_artifact_registry_api(self):
        pass

    async def _create_artifact_registry_repository(self, repository_name: str):
        pass

    async def _login_to_artifact_registry(self):
        pass

    async def _create_gcp_credentials_block(
        self, block_document_name: str, key: dict, client: "PrefectClient"
    ) -> UUID:
        pass

    async def _create_provision_table(
        self, work_pool_name: str, client: "PrefectClient"
    ):
        pass

    async def _customize_resource_names(
        self, work_pool_name: str, client: "PrefectClient"
    ) -> bool:
        pass

    @inject_client
    async def provision(
        self,
        work_pool_name: str,
        base_job_template: dict,
        client: Optional["PrefectClient"] = None,
    ) -> Dict[str, Any]:
        pass
