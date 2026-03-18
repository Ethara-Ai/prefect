from __future__ import annotations

import json
from datetime import timedelta
from typing import TYPE_CHECKING, Any, Callable

from prefect.cli._prompts import prompt_schedules
from prefect.client.schemas.schedules import (
    CronSchedule,
    IntervalSchedule,
    RRuleSchedule,
)
from prefect.types._datetime import parse_datetime
from prefect.utilities.annotations import NotSet
from prefect.utilities.templating import apply_values

if TYPE_CHECKING:
    from rich.console import Console


def _construct_schedules(
    deploy_config: dict[str, Any],
    step_outputs: dict[str, Any],
    *,
    console: "Console",
    is_interactive: Callable[[], bool],
) -> list[dict[str, Any]]:
    pass


def _schedule_config_to_deployment_schedule(
    schedule_config: dict[str, Any],
) -> dict[str, Any]:
    pass
