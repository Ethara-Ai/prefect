from copy import deepcopy
from logging import getLogger
from typing import Any, Dict, List, Optional

from prefect.client.collections import get_collections_metadata_client
from prefect.logging.loggers import get_logger
from prefect.settings import get_current_settings
from prefect.workers.base import BaseWorker


def _is_worker_debug_mode() -> bool:
    pass


async def get_available_work_pool_types() -> List[str]:
    pass


async def get_default_base_job_template_for_infrastructure_type(
    infra_type: str,
) -> Optional[Dict[str, Any]]:
    # Attempt to get the default base job template for the worker type
    # from the local type registry first.
    pass
