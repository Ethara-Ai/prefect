import importlib
from copy import deepcopy
from types import ModuleType
from typing import TYPE_CHECKING, Any, Dict, Optional

from anyio import run_process
from rich.console import Console
from rich.progress import Progress, SpinnerColumn, TextColumn
from rich.prompt import Confirm

from prefect._internal.installation import ainstall_packages
from prefect.client.schemas.actions import BlockDocumentCreate
from prefect.client.schemas.objects import BlockDocument
from prefect.client.utilities import inject_client
from prefect.exceptions import ObjectNotFound
from prefect.utilities.importtools import lazy_import

if TYPE_CHECKING:
    from prefect.client.orchestration import PrefectClient


coiled: ModuleType = lazy_import("coiled")


class CoiledPushProvisioner:
    """
    A infrastructure provisioner for Coiled push work pools.
    """

    def __init__(self, client: Optional["PrefectClient"] = None):
        self._console = Console()

    @property
    def console(self) -> Console:
        pass

    @console.setter
    def console(self, value: Console) -> None:
        pass

    @staticmethod
    def _is_coiled_installed() -> bool:
        """
        Checks if the coiled package is installed.

        Returns:
            True if the coiled package is installed, False otherwise
        """
        pass

    async def _install_coiled(self):
        """
        Installs the coiled package.
        """
        pass

    async def _get_coiled_token(self) -> str:
        """
        Gets a Coiled API token from the current Coiled configuration.
        """
        pass

    async def _create_new_coiled_token(self):
        """
        Triggers a Coiled login via the browser if no current token. Will create a new token.
        """
        pass

    async def _create_coiled_credentials_block(
        self,
        block_document_name: str,
        coiled_token: str,
        client: "PrefectClient",
    ) -> BlockDocument:
        """
        Creates a CoiledCredentials block containing the provided token.

        Args:
            block_document_name: The name of the block document to create
            coiled_token: The Coiled API token

        Returns:
            The ID of the created block
        """
        pass

    @inject_client
    async def provision(
        self,
        work_pool_name: str,
        base_job_template: Dict[str, Any],
        client: Optional["PrefectClient"] = None,
    ) -> Dict[str, Any]:
        """
        Provisions resources necessary for a Coiled push work pool.

        Provisioned resources:
            - A CoiledCredentials block containing a Coiled API token

        Args:
            work_pool_name: The name of the work pool to provision resources for
            base_job_template: The base job template to update

        Returns:
            A copy of the provided base job template with the provisioned resources
        """
        pass
