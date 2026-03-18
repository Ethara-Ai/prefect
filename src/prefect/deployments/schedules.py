from typing import TYPE_CHECKING, Any, List, Optional, Sequence, Union

from prefect.client.schemas.actions import (
    DeploymentScheduleCreate,
    DeploymentScheduleUpdate,
)
from prefect.client.schemas.schedules import is_schedule_type
from prefect.schedules import Schedule

if TYPE_CHECKING:
    from prefect.client.schemas.schedules import SCHEDULE_TYPES

FlexibleScheduleList = Sequence[
    Union[DeploymentScheduleCreate, dict[str, Any], "SCHEDULE_TYPES"]
]


def create_deployment_schedule_create(
    schedule: Union["SCHEDULE_TYPES", "Schedule"],
    active: Optional[bool] = True,
) -> DeploymentScheduleCreate:
    """Create a DeploymentScheduleCreate object from common schedule parameters."""
    pass


def normalize_to_deployment_schedule(
    schedules: Optional["FlexibleScheduleList"],
) -> List[Union[DeploymentScheduleCreate, DeploymentScheduleUpdate]]:
    pass


def _is_server_schema(obj: Any):
    pass
