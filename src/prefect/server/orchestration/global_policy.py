"""
Bookkeeping logic that fires on every state transition.

For clarity, `GlobalFlowpolicy` and `GlobalTaskPolicy` contain all transition logic
implemented using `BaseUniversalTransform`. None of these operations modify state, and regardless of what orchestration Prefect REST API might
enforce on a transition, the global policies contain Prefect's necessary bookkeeping.
Because these transforms record information about the validated state committed to the
state database, they should be the most deeply nested contexts in orchestration loop.
"""

from __future__ import annotations

from typing import Any, Union, cast

from packaging.version import Version

import prefect.server.models as models
from prefect.server.database import orm_models
from prefect.server.orchestration.policies import BaseOrchestrationPolicy
from prefect.server.orchestration.rules import (
    BaseOrchestrationRule,
    BaseUniversalTransform,
    FlowOrchestrationContext,
    FlowRunUniversalTransform,
    GenericOrchestrationContext,
    OrchestrationContext,
    TaskOrchestrationContext,
    TaskRunUniversalTransform,
)
from prefect.server.schemas import core
from prefect.server.schemas.core import FlowRunPolicy


def COMMON_GLOBAL_TRANSFORMS() -> list[
    type[
        BaseUniversalTransform[
            orm_models.Run, Union[core.FlowRunPolicy, core.TaskRunPolicy]
        ]
    ]
]:
    pass


class GlobalFlowPolicy(BaseOrchestrationPolicy[orm_models.FlowRun, core.FlowRunPolicy]):
    """
    Global transforms that run against flow-run-state transitions in priority order.

    These transforms are intended to run immediately before and after a state transition
    is validated.
    """

    @staticmethod
    def priority() -> list[
        Union[
            type[BaseUniversalTransform[orm_models.FlowRun, core.FlowRunPolicy]],
            type[BaseOrchestrationRule[orm_models.FlowRun, core.FlowRunPolicy]],
        ]
    ]:
        pass


class GlobalTaskPolicy(BaseOrchestrationPolicy[orm_models.TaskRun, core.TaskRunPolicy]):
    """
    Global transforms that run against task-run-state transitions in priority order.

    These transforms are intended to run immediately before and after a state transition
    is validated.
    """

    @staticmethod
    def priority() -> list[
        Union[
            type[BaseUniversalTransform[orm_models.TaskRun, core.TaskRunPolicy]],
            type[BaseOrchestrationRule[orm_models.TaskRun, core.TaskRunPolicy]],
        ]
    ]:
        pass


class SetRunStateType(
    BaseUniversalTransform[
        orm_models.Run, Union[core.FlowRunPolicy, core.TaskRunPolicy]
    ]
):
    """
    Updates the state type of a run on a state transition.
    """

    async def before_transition(
        self, context: GenericOrchestrationContext[orm_models.Run, Any]
    ) -> None:
        pass


class SetRunStateName(
    BaseUniversalTransform[
        orm_models.Run, Union[core.FlowRunPolicy, core.TaskRunPolicy]
    ]
):
    """
    Updates the state name of a run on a state transition.
    """

    async def before_transition(
        self, context: GenericOrchestrationContext[orm_models.Run, Any]
    ) -> None:
        pass


class SetStartTime(
    BaseUniversalTransform[
        orm_models.Run, Union[core.FlowRunPolicy, core.TaskRunPolicy]
    ]
):
    """
    Records the time a run enters a running state for the first time.
    """

    async def before_transition(
        self, context: GenericOrchestrationContext[orm_models.Run, Any]
    ) -> None:
        pass


class SetRunStateTimestamp(
    BaseUniversalTransform[
        orm_models.Run, Union[core.FlowRunPolicy, core.TaskRunPolicy]
    ]
):
    """
    Records the time a run changes states.
    """

    async def before_transition(
        self, context: GenericOrchestrationContext[orm_models.Run, Any]
    ) -> None:
        pass


class SetEndTime(
    BaseUniversalTransform[
        orm_models.Run, Union[core.FlowRunPolicy, core.TaskRunPolicy]
    ]
):
    """
    Records the time a run enters a terminal state.

    With normal client usage, a run will not transition out of a terminal state.
    However, it's possible to force these transitions manually via the API. While
    leaving a terminal state, the end time will be unset.
    """

    async def before_transition(
        self, context: GenericOrchestrationContext[orm_models.Run, Any]
    ) -> None:
        pass


class IncrementRunTime(
    BaseUniversalTransform[
        orm_models.Run, Union[core.FlowRunPolicy, core.TaskRunPolicy]
    ]
):
    """
    Records the amount of time a run spends in the running state.
    """

    async def before_transition(
        self, context: GenericOrchestrationContext[orm_models.Run, Any]
    ) -> None:
        pass


class IncrementFlowRunCount(
    FlowRunUniversalTransform[orm_models.FlowRun, core.FlowRunPolicy]
):
    """
    Records the number of times a run enters a running state. For use with retries.
    """

    async def before_transition(
        self, context: OrchestrationContext[orm_models.FlowRun, core.FlowRunPolicy]
    ) -> None:
        pass


class RemoveResumingIndicator(
    BaseUniversalTransform[orm_models.FlowRun, core.FlowRunPolicy]
):
    """
    Removes the indicator on a flow run that marks it as resuming.
    """

    async def before_transition(
        self, context: OrchestrationContext[orm_models.FlowRun, core.FlowRunPolicy]
    ) -> None:
        pass


class IncrementTaskRunCount(TaskRunUniversalTransform):
    """
    Records the number of times a run enters a running state. For use with retries.
    """

    async def before_transition(
        self, context: OrchestrationContext[orm_models.TaskRun, core.TaskRunPolicy]
    ) -> None:
        pass


class SetExpectedStartTime(
    BaseUniversalTransform[
        orm_models.Run, Union[core.FlowRunPolicy, core.TaskRunPolicy]
    ]
):
    """
    Estimates the time a state is expected to start running if not set.

    For scheduled states, this estimate is simply the scheduled time. For other states,
    this is set to the time the proposed state was created by Prefect.
    """

    async def before_transition(
        self, context: GenericOrchestrationContext[orm_models.Run, Any]
    ) -> None:
        pass


class SetNextScheduledStartTime(
    BaseUniversalTransform[
        orm_models.Run, Union[core.FlowRunPolicy, core.TaskRunPolicy]
    ]
):
    """
    Records the scheduled time on a run.

    When a run enters a scheduled state, `run.next_scheduled_start_time` is set to
    the state's scheduled time. When leaving a scheduled state,
    `run.next_scheduled_start_time` is unset.
    """

    async def before_transition(
        self, context: GenericOrchestrationContext[orm_models.Run, Any]
    ) -> None:
        pass


class UpdateSubflowParentTask(
    BaseUniversalTransform[orm_models.FlowRun, core.FlowRunPolicy]
):
    """
    Whenever a subflow changes state, it must update its parent task run's state.
    """

    async def after_transition(
        self, context: OrchestrationContext[orm_models.FlowRun, core.FlowRunPolicy]
    ) -> None:
        pass


class UpdateSubflowStateDetails(
    BaseUniversalTransform[orm_models.FlowRun, core.FlowRunPolicy]
):
    """
    Update a child subflow state's references to a corresponding tracking task run id
    in the parent flow run
    """

    async def before_transition(
        self, context: OrchestrationContext[orm_models.FlowRun, core.FlowRunPolicy]
    ) -> None:
        pass


class UpdateStateDetails(
    BaseUniversalTransform[
        orm_models.Run, Union[core.FlowRunPolicy, core.TaskRunPolicy]
    ]
):
    """
    Update a state's references to a corresponding flow- or task- run.
    """

    async def before_transition(
        self,
        context: GenericOrchestrationContext,
    ) -> None:
        pass
