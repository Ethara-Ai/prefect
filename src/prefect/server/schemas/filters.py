"""
Schemas that define Prefect REST API filtering operations.

Each filter schema includes logic for transforming itself into a SQL `where` clause.
"""

from collections.abc import Iterable, Sequence
from typing import TYPE_CHECKING, ClassVar, Optional
from uuid import UUID

from pydantic import ConfigDict, Field
from sqlalchemy.sql.functions import coalesce

import prefect.server.schemas as schemas
from prefect.server.utilities.schemas.bases import PrefectBaseModel
from prefect.server.utilities.text_search_parser import (
    parse_text_search_query,
)
from prefect.types import DateTime
from prefect.utilities.collections import AutoEnum
from prefect.utilities.importtools import lazy_import

if TYPE_CHECKING:
    import sqlalchemy as sa
    from sqlalchemy.dialects import postgresql

    from prefect.server.database import PrefectDBInterface
    from prefect.server.schemas.core import Log
else:
    sa = lazy_import("sqlalchemy")
    postgresql = lazy_import("sqlalchemy.dialects.postgresql")

# TODO: Consider moving the `as_sql_filter` functions out of here since they are a
#       database model level function and do not properly separate concerns when
#       present in the schemas module


def _as_array(elems: Sequence[str]) -> sa.ColumnElement[Sequence[str]]:
    pass


class Operator(AutoEnum):
    """Operators for combining filter criteria."""

    and_ = AutoEnum.auto()
    or_ = AutoEnum.auto()


class PrefectFilterBaseModel(PrefectBaseModel):
    """Base model for Prefect filters"""

    model_config: ClassVar[ConfigDict] = ConfigDict(extra="forbid")

    def as_sql_filter(self) -> sa.ColumnElement[bool]:
        """Generate SQL filter from provided filter parameters. If no filters parameters are available, return a TRUE filter."""
        pass

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        """Return a list of boolean filter statements based on filter parameters"""
        raise NotImplementedError("_get_filter_list must be implemented")


class PrefectOperatorFilterBaseModel(PrefectFilterBaseModel):
    """Base model for Prefect filters that combines criteria with a user-provided operator"""

    operator: Operator = Field(
        default=Operator.and_,
        description="Operator for combining filter criteria. Defaults to 'and_'.",
    )

    def as_sql_filter(self) -> sa.ColumnElement[bool]:
        pass


class FlowFilterId(PrefectFilterBaseModel):
    """Filter by `Flow.id`."""

    any_: Optional[list[UUID]] = Field(
        default=None, description="A list of flow ids to include"
    )
    not_any_: Optional[list[UUID]] = Field(
        default=None, description="A list of flow ids to exclude"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class FlowFilterDeployment(PrefectOperatorFilterBaseModel):
    """Filter by flows by deployment"""

    is_null_: Optional[bool] = Field(
        default=None,
        description="If true, only include flows without deployments",
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class FlowFilterName(PrefectFilterBaseModel):
    """Filter by `Flow.name`."""

    any_: Optional[list[str]] = Field(
        default=None,
        description="A list of flow names to include",
        examples=[["my-flow-1", "my-flow-2"]],
    )

    like_: Optional[str] = Field(
        default=None,
        description=(
            "A case-insensitive partial match. For example, "
            " passing 'marvin' will match "
            "'marvin', 'sad-Marvin', and 'marvin-robot'."
        ),
        examples=["marvin"],
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class FlowFilterTags(PrefectOperatorFilterBaseModel):
    """Filter by `Flow.tags`."""

    all_: Optional[list[str]] = Field(
        default=None,
        examples=[["tag-1", "tag-2"]],
        description=(
            "A list of tags. Flows will be returned only if their tags are a superset"
            " of the list"
        ),
    )
    is_null_: Optional[bool] = Field(
        default=None, description="If true, only include flows without tags"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class FlowFilter(PrefectOperatorFilterBaseModel):
    """Filter for flows. Only flows matching all criteria will be returned."""

    id: Optional[FlowFilterId] = Field(
        default=None, description="Filter criteria for `Flow.id`"
    )
    deployment: Optional[FlowFilterDeployment] = Field(
        default=None, description="Filter criteria for Flow deployments"
    )
    name: Optional[FlowFilterName] = Field(
        default=None, description="Filter criteria for `Flow.name`"
    )
    tags: Optional[FlowFilterTags] = Field(
        default=None, description="Filter criteria for `Flow.tags`"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class FlowRunFilterId(PrefectFilterBaseModel):
    """Filter by `FlowRun.id`."""

    any_: Optional[list[UUID]] = Field(
        default=None, description="A list of flow run ids to include"
    )
    not_any_: Optional[list[UUID]] = Field(
        default=None, description="A list of flow run ids to exclude"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class FlowRunFilterName(PrefectFilterBaseModel):
    """Filter by `FlowRun.name`."""

    any_: Optional[list[str]] = Field(
        default=None,
        description="A list of flow run names to include",
        examples=[["my-flow-run-1", "my-flow-run-2"]],
    )

    like_: Optional[str] = Field(
        default=None,
        description=(
            "A case-insensitive partial match. For example, "
            " passing 'marvin' will match "
            "'marvin', 'sad-Marvin', and 'marvin-robot'."
        ),
        examples=["marvin"],
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class FlowRunFilterTags(PrefectOperatorFilterBaseModel):
    """Filter by `FlowRun.tags`."""

    all_: Optional[list[str]] = Field(
        default=None,
        examples=[["tag-1", "tag-2"]],
        description=(
            "A list of tags. Flow runs will be returned only if their tags are a"
            " superset of the list"
        ),
    )

    any_: Optional[list[str]] = Field(
        default=None,
        examples=[["tag-1", "tag-2"]],
        description="A list of tags to include",
    )

    is_null_: Optional[bool] = Field(
        default=None, description="If true, only include flow runs without tags"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class FlowRunFilterDeploymentId(PrefectOperatorFilterBaseModel):
    """Filter by `FlowRun.deployment_id`."""

    any_: Optional[list[UUID]] = Field(
        default=None, description="A list of flow run deployment ids to include"
    )
    is_null_: Optional[bool] = Field(
        default=None,
        description="If true, only include flow runs without deployment ids",
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class FlowRunFilterWorkQueueName(PrefectOperatorFilterBaseModel):
    """Filter by `FlowRun.work_queue_name`."""

    any_: Optional[list[str]] = Field(
        default=None,
        description="A list of work queue names to include",
        examples=[["work_queue_1", "work_queue_2"]],
    )
    is_null_: Optional[bool] = Field(
        default=None,
        description="If true, only include flow runs without work queue names",
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class FlowRunFilterStateType(PrefectFilterBaseModel):
    """Filter by `FlowRun.state_type`."""

    any_: Optional[list[schemas.states.StateType]] = Field(
        default=None, description="A list of flow run state types to include"
    )
    not_any_: Optional[list[schemas.states.StateType]] = Field(
        default=None, description="A list of flow run state types to exclude"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class FlowRunFilterStateName(PrefectFilterBaseModel):
    """Filter by `FlowRun.state_name`."""

    any_: Optional[list[str]] = Field(
        default=None, description="A list of flow run state names to include"
    )
    not_any_: Optional[list[str]] = Field(
        default=None, description="A list of flow run state names to exclude"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class FlowRunFilterState(PrefectOperatorFilterBaseModel):
    """Filter by `FlowRun.state_type` and `FlowRun.state_name`."""

    type: Optional[FlowRunFilterStateType] = Field(
        default=None, description="Filter criteria for `FlowRun.state_type`"
    )
    name: Optional[FlowRunFilterStateName] = Field(
        default=None, description="Filter criteria for `FlowRun.state_name`"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class FlowRunFilterFlowVersion(PrefectFilterBaseModel):
    """Filter by `FlowRun.flow_version`."""

    any_: Optional[list[str]] = Field(
        default=None, description="A list of flow run flow_versions to include"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class FlowRunFilterStartTime(PrefectFilterBaseModel):
    """Filter by `FlowRun.start_time`."""

    before_: Optional[DateTime] = Field(
        default=None,
        description="Only include flow runs starting at or before this time",
    )
    after_: Optional[DateTime] = Field(
        default=None,
        description="Only include flow runs starting at or after this time",
    )
    is_null_: Optional[bool] = Field(
        default=None, description="If true, only return flow runs without a start time"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class FlowRunFilterEndTime(PrefectFilterBaseModel):
    """Filter by `FlowRun.end_time`."""

    before_: Optional[DateTime] = Field(
        default=None,
        description="Only include flow runs ending at or before this time",
    )
    after_: Optional[DateTime] = Field(
        default=None,
        description="Only include flow runs ending at or after this time",
    )
    is_null_: Optional[bool] = Field(
        default=None, description="If true, only return flow runs without an end time"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class FlowRunFilterExpectedStartTime(PrefectFilterBaseModel):
    """Filter by `FlowRun.expected_start_time`."""

    before_: Optional[DateTime] = Field(
        default=None,
        description="Only include flow runs scheduled to start at or before this time",
    )
    after_: Optional[DateTime] = Field(
        default=None,
        description="Only include flow runs scheduled to start at or after this time",
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class FlowRunFilterNextScheduledStartTime(PrefectFilterBaseModel):
    """Filter by `FlowRun.next_scheduled_start_time`."""

    before_: Optional[DateTime] = Field(
        default=None,
        description=(
            "Only include flow runs with a next_scheduled_start_time or before this"
            " time"
        ),
    )
    after_: Optional[DateTime] = Field(
        default=None,
        description=(
            "Only include flow runs with a next_scheduled_start_time at or after this"
            " time"
        ),
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class FlowRunFilterParentFlowRunId(PrefectOperatorFilterBaseModel):
    """Filter for subflows of a given flow run"""

    any_: Optional[list[UUID]] = Field(
        default=None, description="A list of parent flow run ids to include"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class FlowRunFilterParentTaskRunId(PrefectOperatorFilterBaseModel):
    """Filter by `FlowRun.parent_task_run_id`."""

    any_: Optional[list[UUID]] = Field(
        default=None, description="A list of flow run parent_task_run_ids to include"
    )
    is_null_: Optional[bool] = Field(
        default=None,
        description="If true, only include flow runs without parent_task_run_id",
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class FlowRunFilterIdempotencyKey(PrefectFilterBaseModel):
    """Filter by FlowRun.idempotency_key."""

    any_: Optional[list[str]] = Field(
        default=None, description="A list of flow run idempotency keys to include"
    )
    not_any_: Optional[list[str]] = Field(
        default=None, description="A list of flow run idempotency keys to exclude"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class FlowRunFilterCreatedBy(PrefectOperatorFilterBaseModel):
    """Filter by `FlowRun.created_by`."""

    id_: Optional[list[UUID]] = Field(
        default=None,
        description="A list of creator IDs to include",
    )
    type_: Optional[list[str]] = Field(
        default=None,
        description=(
            "A list of creator types to include. For example, 'DEPLOYMENT' for "
            "scheduled runs or 'AUTOMATION' for runs triggered by automations."
        ),
        examples=[["DEPLOYMENT", "AUTOMATION"]],
    )
    is_null_: Optional[bool] = Field(
        default=None,
        description="If true, only include flow runs without a creator",
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class FlowRunFilter(PrefectOperatorFilterBaseModel):
    """Filter flow runs. Only flow runs matching all criteria will be returned"""

    id: Optional[FlowRunFilterId] = Field(
        default=None, description="Filter criteria for `FlowRun.id`"
    )
    name: Optional[FlowRunFilterName] = Field(
        default=None, description="Filter criteria for `FlowRun.name`"
    )
    tags: Optional[FlowRunFilterTags] = Field(
        default=None, description="Filter criteria for `FlowRun.tags`"
    )
    deployment_id: Optional[FlowRunFilterDeploymentId] = Field(
        default=None, description="Filter criteria for `FlowRun.deployment_id`"
    )
    work_queue_name: Optional[FlowRunFilterWorkQueueName] = Field(
        default=None, description="Filter criteria for `FlowRun.work_queue_name"
    )
    state: Optional[FlowRunFilterState] = Field(
        default=None, description="Filter criteria for `FlowRun.state`"
    )
    flow_version: Optional[FlowRunFilterFlowVersion] = Field(
        default=None, description="Filter criteria for `FlowRun.flow_version`"
    )
    start_time: Optional[FlowRunFilterStartTime] = Field(
        default=None, description="Filter criteria for `FlowRun.start_time`"
    )
    end_time: Optional[FlowRunFilterEndTime] = Field(
        default=None, description="Filter criteria for `FlowRun.end_time`"
    )
    expected_start_time: Optional[FlowRunFilterExpectedStartTime] = Field(
        default=None, description="Filter criteria for `FlowRun.expected_start_time`"
    )
    next_scheduled_start_time: Optional[FlowRunFilterNextScheduledStartTime] = Field(
        default=None,
        description="Filter criteria for `FlowRun.next_scheduled_start_time`",
    )
    parent_flow_run_id: Optional[FlowRunFilterParentFlowRunId] = Field(
        default=None, description="Filter criteria for subflows of the given flow runs"
    )
    parent_task_run_id: Optional[FlowRunFilterParentTaskRunId] = Field(
        default=None, description="Filter criteria for `FlowRun.parent_task_run_id`"
    )
    idempotency_key: Optional[FlowRunFilterIdempotencyKey] = Field(
        default=None, description="Filter criteria for `FlowRun.idempotency_key`"
    )
    created_by: Optional[FlowRunFilterCreatedBy] = Field(
        default=None, description="Filter criteria for `FlowRun.created_by`"
    )

    def only_filters_on_id(self) -> bool:
        pass

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class TaskRunFilterFlowRunId(PrefectOperatorFilterBaseModel):
    """Filter by `TaskRun.flow_run_id`."""

    any_: Optional[list[UUID]] = Field(
        default=None, description="A list of task run flow run ids to include"
    )

    is_null_: Optional[bool] = Field(
        default=False, description="Filter for task runs with None as their flow run id"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class TaskRunFilterId(PrefectFilterBaseModel):
    """Filter by `TaskRun.id`."""

    any_: Optional[list[UUID]] = Field(
        default=None, description="A list of task run ids to include"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class TaskRunFilterName(PrefectFilterBaseModel):
    """Filter by `TaskRun.name`."""

    any_: Optional[list[str]] = Field(
        default=None,
        description="A list of task run names to include",
        examples=[["my-task-run-1", "my-task-run-2"]],
    )

    like_: Optional[str] = Field(
        default=None,
        description=(
            "A case-insensitive partial match. For example, "
            " passing 'marvin' will match "
            "'marvin', 'sad-Marvin', and 'marvin-robot'."
        ),
        examples=["marvin"],
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class TaskRunFilterTags(PrefectOperatorFilterBaseModel):
    """Filter by `TaskRun.tags`."""

    all_: Optional[list[str]] = Field(
        default=None,
        examples=[["tag-1", "tag-2"]],
        description=(
            "A list of tags. Task runs will be returned only if their tags are a"
            " superset of the list"
        ),
    )
    is_null_: Optional[bool] = Field(
        default=None, description="If true, only include task runs without tags"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class TaskRunFilterStateType(PrefectFilterBaseModel):
    """Filter by `TaskRun.state_type`."""

    any_: Optional[list[schemas.states.StateType]] = Field(
        default=None, description="A list of task run state types to include"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class TaskRunFilterStateName(PrefectFilterBaseModel):
    """Filter by `TaskRun.state_name`."""

    any_: Optional[list[str]] = Field(
        default=None, description="A list of task run state names to include"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class TaskRunFilterState(PrefectOperatorFilterBaseModel):
    """Filter by `TaskRun.type` and `TaskRun.name`."""

    type: Optional[TaskRunFilterStateType] = Field(
        default=None, description="Filter criteria for `TaskRun.state_type`"
    )
    name: Optional[TaskRunFilterStateName] = Field(
        default=None, description="Filter criteria for `TaskRun.state_name`"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class TaskRunFilterSubFlowRuns(PrefectFilterBaseModel):
    """Filter by `TaskRun.subflow_run`."""

    exists_: Optional[bool] = Field(
        default=None,
        description=(
            "If true, only include task runs that are subflow run parents; if false,"
            " exclude parent task runs"
        ),
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class TaskRunFilterStartTime(PrefectFilterBaseModel):
    """Filter by `TaskRun.start_time`."""

    before_: Optional[DateTime] = Field(
        default=None,
        description="Only include task runs starting at or before this time",
    )
    after_: Optional[DateTime] = Field(
        default=None,
        description="Only include task runs starting at or after this time",
    )
    is_null_: Optional[bool] = Field(
        default=None, description="If true, only return task runs without a start time"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class TaskRunFilterEndTime(PrefectFilterBaseModel):
    """Filter by `TaskRun.end_time`."""

    before_: Optional[DateTime] = Field(
        default=None,
        description="Only include task runs ending at or before this time",
    )
    after_: Optional[DateTime] = Field(
        default=None,
        description="Only include task runs ending at or after this time",
    )
    is_null_: Optional[bool] = Field(
        default=None, description="If true, only return task runs without an end time"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class TaskRunFilterExpectedStartTime(PrefectFilterBaseModel):
    """Filter by `TaskRun.expected_start_time`."""

    before_: Optional[DateTime] = Field(
        default=None,
        description="Only include task runs expected to start at or before this time",
    )
    after_: Optional[DateTime] = Field(
        default=None,
        description="Only include task runs expected to start at or after this time",
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class TaskRunFilter(PrefectOperatorFilterBaseModel):
    """Filter task runs. Only task runs matching all criteria will be returned"""

    id: Optional[TaskRunFilterId] = Field(
        default=None, description="Filter criteria for `TaskRun.id`"
    )
    name: Optional[TaskRunFilterName] = Field(
        default=None, description="Filter criteria for `TaskRun.name`"
    )
    tags: Optional[TaskRunFilterTags] = Field(
        default=None, description="Filter criteria for `TaskRun.tags`"
    )
    state: Optional[TaskRunFilterState] = Field(
        default=None, description="Filter criteria for `TaskRun.state`"
    )
    start_time: Optional[TaskRunFilterStartTime] = Field(
        default=None, description="Filter criteria for `TaskRun.start_time`"
    )
    end_time: Optional[TaskRunFilterEndTime] = Field(
        default=None, description="Filter criteria for `TaskRun.end_time`"
    )
    expected_start_time: Optional[TaskRunFilterExpectedStartTime] = Field(
        default=None, description="Filter criteria for `TaskRun.expected_start_time`"
    )
    subflow_runs: Optional[TaskRunFilterSubFlowRuns] = Field(
        default=None, description="Filter criteria for `TaskRun.subflow_run`"
    )
    flow_run_id: Optional[TaskRunFilterFlowRunId] = Field(
        default=None, description="Filter criteria for `TaskRun.flow_run_id`"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class DeploymentFilterId(PrefectFilterBaseModel):
    """Filter by `Deployment.id`."""

    any_: Optional[list[UUID]] = Field(
        default=None, description="A list of deployment ids to include"
    )
    not_any_: Optional[list[UUID]] = Field(
        default=None, description="A list of deployment ids to exclude"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class DeploymentFilterName(PrefectFilterBaseModel):
    """Filter by `Deployment.name`."""

    any_: Optional[list[str]] = Field(
        default=None,
        description="A list of deployment names to include",
        examples=[["my-deployment-1", "my-deployment-2"]],
    )

    like_: Optional[str] = Field(
        default=None,
        description=(
            "A case-insensitive partial match. For example, "
            " passing 'marvin' will match "
            "'marvin', 'sad-Marvin', and 'marvin-robot'."
        ),
        examples=["marvin"],
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class DeploymentOrFlowNameFilter(PrefectFilterBaseModel):
    """Filter by `Deployment.name` or `Flow.name` with a single input string for ilike filtering."""

    like_: Optional[str] = Field(
        default=None,
        description=(
            "A case-insensitive partial match on deployment or flow names. For example, "
            "passing 'example' might match deployments or flows with 'example' in their names."
        ),
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class DeploymentFilterPaused(PrefectFilterBaseModel):
    """Filter by `Deployment.paused`."""

    eq_: Optional[bool] = Field(
        default=None,
        description="Only returns where deployment is/is not paused",
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class DeploymentFilterWorkQueueName(PrefectFilterBaseModel):
    """Filter by `Deployment.work_queue_name`."""

    any_: Optional[list[str]] = Field(
        default=None,
        description="A list of work queue names to include",
        examples=[["work_queue_1", "work_queue_2"]],
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class DeploymentFilterConcurrencyLimit(PrefectFilterBaseModel):
    """DEPRECATED: Prefer `Deployment.concurrency_limit_id` over `Deployment.concurrency_limit`."""

    ge_: Optional[int] = Field(
        default=None,
        description="Only include deployments with a concurrency limit greater than or equal to this value",
    )

    le_: Optional[int] = Field(
        default=None,
        description="Only include deployments with a concurrency limit less than or equal to this value",
    )
    is_null_: Optional[bool] = Field(
        default=None,
        description="If true, only include deployments without a concurrency limit",
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> list[sa.ColumnElement[bool]]:
        # This used to filter on an `int` column that was moved to a `ForeignKey` relationship
        # This filter is now deprecated rather than support filtering on the new relationship
        pass


class DeploymentFilterTags(PrefectOperatorFilterBaseModel):
    """Filter by `Deployment.tags`."""

    all_: Optional[list[str]] = Field(
        default=None,
        examples=[["tag-1", "tag-2"]],
        description=(
            "A list of tags. Deployments will be returned only if their tags are a"
            " superset of the list"
        ),
    )
    any_: Optional[list[str]] = Field(
        default=None,
        examples=[["tag-1", "tag-2"]],
        description="A list of tags to include",
    )

    is_null_: Optional[bool] = Field(
        default=None, description="If true, only include deployments without tags"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class DeploymentFilter(PrefectOperatorFilterBaseModel):
    """Filter for deployments. Only deployments matching all criteria will be returned."""

    id: Optional[DeploymentFilterId] = Field(
        default=None, description="Filter criteria for `Deployment.id`"
    )
    name: Optional[DeploymentFilterName] = Field(
        default=None, description="Filter criteria for `Deployment.name`"
    )
    flow_or_deployment_name: Optional[DeploymentOrFlowNameFilter] = Field(
        default=None, description="Filter criteria for `Deployment.name` or `Flow.name`"
    )
    paused: Optional[DeploymentFilterPaused] = Field(
        default=None, description="Filter criteria for `Deployment.paused`"
    )
    tags: Optional[DeploymentFilterTags] = Field(
        default=None, description="Filter criteria for `Deployment.tags`"
    )
    work_queue_name: Optional[DeploymentFilterWorkQueueName] = Field(
        default=None, description="Filter criteria for `Deployment.work_queue_name`"
    )
    concurrency_limit: Optional[DeploymentFilterConcurrencyLimit] = Field(
        default=None,
        description="DEPRECATED: Prefer `Deployment.concurrency_limit_id` over `Deployment.concurrency_limit`. If provided, will be ignored for backwards-compatibility. Will be removed after December 2024.",
        deprecated=True,
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class DeploymentScheduleFilterActive(PrefectFilterBaseModel):
    """Filter by `DeploymentSchedule.active`."""

    eq_: Optional[bool] = Field(
        default=None,
        description="Only returns where deployment schedule is/is not active",
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class DeploymentScheduleFilter(PrefectOperatorFilterBaseModel):
    """Filter for deployments. Only deployments matching all criteria will be returned."""

    active: Optional[DeploymentScheduleFilterActive] = Field(
        default=None, description="Filter criteria for `DeploymentSchedule.active`"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class LogFilterName(PrefectFilterBaseModel):
    """Filter by `Log.name`."""

    any_: Optional[list[str]] = Field(
        default=None,
        description="A list of log names to include",
        examples=[["prefect.logger.flow_runs", "prefect.logger.task_runs"]],
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class LogFilterLevel(PrefectFilterBaseModel):
    """Filter by `Log.level`."""

    ge_: Optional[int] = Field(
        default=None,
        description="Include logs with a level greater than or equal to this level",
        examples=[20],
    )

    le_: Optional[int] = Field(
        default=None,
        description="Include logs with a level less than or equal to this level",
        examples=[50],
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class LogFilterTimestamp(PrefectFilterBaseModel):
    """Filter by `Log.timestamp`."""

    before_: Optional[DateTime] = Field(
        default=None,
        description="Only include logs with a timestamp at or before this time",
    )
    after_: Optional[DateTime] = Field(
        default=None,
        description="Only include logs with a timestamp at or after this time",
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class LogFilterFlowRunId(PrefectFilterBaseModel):
    """Filter by `Log.flow_run_id`."""

    any_: Optional[list[UUID]] = Field(
        default=None, description="A list of flow run IDs to include"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class LogFilterTaskRunId(PrefectFilterBaseModel):
    """Filter by `Log.task_run_id`."""

    any_: Optional[list[UUID]] = Field(
        default=None, description="A list of task run IDs to include"
    )

    is_null_: Optional[bool] = Field(
        default=None,
        description="If true, only include logs without a task run id",
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class LogFilterTextSearch(PrefectFilterBaseModel):
    """Filter by text search across log content."""

    query: str = Field(
        description="Text search query string",
        examples=[
            "error",
            "error -debug",
            '"connection timeout"',
            "+required -excluded",
        ],
        max_length=200,
    )

    def includes(self, log: "Log") -> bool:
        """Check if this text filter includes the given log."""
        pass

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        """Build SQLAlchemy WHERE clauses for text search"""
        pass


class LogFilter(PrefectOperatorFilterBaseModel):
    """Filter logs. Only logs matching all criteria will be returned"""

    level: Optional[LogFilterLevel] = Field(
        default=None, description="Filter criteria for `Log.level`"
    )
    timestamp: Optional[LogFilterTimestamp] = Field(
        default=None, description="Filter criteria for `Log.timestamp`"
    )
    flow_run_id: Optional[LogFilterFlowRunId] = Field(
        default=None, description="Filter criteria for `Log.flow_run_id`"
    )
    task_run_id: Optional[LogFilterTaskRunId] = Field(
        default=None, description="Filter criteria for `Log.task_run_id`"
    )
    text: Optional[LogFilterTextSearch] = Field(
        default=None, description="Filter criteria for text search across log content"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class FilterSet(PrefectBaseModel):
    """A collection of filters for common objects"""

    flows: FlowFilter = Field(
        default_factory=FlowFilter, description="Filters that apply to flows"
    )
    flow_runs: FlowRunFilter = Field(
        default_factory=FlowRunFilter, description="Filters that apply to flow runs"
    )
    task_runs: TaskRunFilter = Field(
        default_factory=TaskRunFilter, description="Filters that apply to task runs"
    )
    deployments: DeploymentFilter = Field(
        default_factory=DeploymentFilter,
        description="Filters that apply to deployments",
    )


class BlockTypeFilterName(PrefectFilterBaseModel):
    """Filter by `BlockType.name`"""

    like_: Optional[str] = Field(
        default=None,
        description=(
            "A case-insensitive partial match. For example, "
            " passing 'marvin' will match "
            "'marvin', 'sad-Marvin', and 'marvin-robot'."
        ),
        examples=["marvin"],
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class BlockTypeFilterSlug(PrefectFilterBaseModel):
    """Filter by `BlockType.slug`"""

    any_: Optional[list[str]] = Field(
        default=None, description="A list of slugs to match"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class BlockTypeFilter(PrefectFilterBaseModel):
    """Filter BlockTypes"""

    name: Optional[BlockTypeFilterName] = Field(
        default=None, description="Filter criteria for `BlockType.name`"
    )

    slug: Optional[BlockTypeFilterSlug] = Field(
        default=None, description="Filter criteria for `BlockType.slug`"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class BlockSchemaFilterBlockTypeId(PrefectFilterBaseModel):
    """Filter by `BlockSchema.block_type_id`."""

    any_: Optional[list[UUID]] = Field(
        default=None, description="A list of block type ids to include"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class BlockSchemaFilterId(PrefectFilterBaseModel):
    """Filter by BlockSchema.id"""

    any_: Optional[list[UUID]] = Field(
        default=None, description="A list of IDs to include"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class BlockSchemaFilterCapabilities(PrefectFilterBaseModel):
    """Filter by `BlockSchema.capabilities`"""

    all_: Optional[list[str]] = Field(
        default=None,
        examples=[["write-storage", "read-storage"]],
        description=(
            "A list of block capabilities. Block entities will be returned only if an"
            " associated block schema has a superset of the defined capabilities."
        ),
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class BlockSchemaFilterVersion(PrefectFilterBaseModel):
    """Filter by `BlockSchema.capabilities`"""

    any_: Optional[list[str]] = Field(
        default=None,
        examples=[["2.0.0", "2.1.0"]],
        description="A list of block schema versions.",
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class BlockSchemaFilter(PrefectOperatorFilterBaseModel):
    """Filter BlockSchemas"""

    block_type_id: Optional[BlockSchemaFilterBlockTypeId] = Field(
        default=None, description="Filter criteria for `BlockSchema.block_type_id`"
    )
    block_capabilities: Optional[BlockSchemaFilterCapabilities] = Field(
        default=None, description="Filter criteria for `BlockSchema.capabilities`"
    )
    id: Optional[BlockSchemaFilterId] = Field(
        default=None, description="Filter criteria for `BlockSchema.id`"
    )
    version: Optional[BlockSchemaFilterVersion] = Field(
        default=None, description="Filter criteria for `BlockSchema.version`"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class BlockDocumentFilterIsAnonymous(PrefectFilterBaseModel):
    """Filter by `BlockDocument.is_anonymous`."""

    eq_: Optional[bool] = Field(
        default=None,
        description=(
            "Filter block documents for only those that are or are not anonymous."
        ),
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class BlockDocumentFilterBlockTypeId(PrefectFilterBaseModel):
    """Filter by `BlockDocument.block_type_id`."""

    any_: Optional[list[UUID]] = Field(
        default=None, description="A list of block type ids to include"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class BlockDocumentFilterId(PrefectFilterBaseModel):
    """Filter by `BlockDocument.id`."""

    any_: Optional[list[UUID]] = Field(
        default=None, description="A list of block ids to include"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class BlockDocumentFilterName(PrefectFilterBaseModel):
    """Filter by `BlockDocument.name`."""

    any_: Optional[list[str]] = Field(
        default=None, description="A list of block names to include"
    )
    like_: Optional[str] = Field(
        default=None,
        description=(
            "A string to match block names against. This can include "
            "SQL wildcard characters like `%` and `_`."
        ),
        examples=["my-block%"],
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class BlockDocumentFilter(PrefectOperatorFilterBaseModel):
    """Filter BlockDocuments. Only BlockDocuments matching all criteria will be returned"""

    id: Optional[BlockDocumentFilterId] = Field(
        default=None, description="Filter criteria for `BlockDocument.id`"
    )
    is_anonymous: Optional[BlockDocumentFilterIsAnonymous] = Field(
        # default is to exclude anonymous blocks
        BlockDocumentFilterIsAnonymous(eq_=False),
        description=(
            "Filter criteria for `BlockDocument.is_anonymous`. "
            "Defaults to excluding anonymous blocks."
        ),
    )
    block_type_id: Optional[BlockDocumentFilterBlockTypeId] = Field(
        default=None, description="Filter criteria for `BlockDocument.block_type_id`"
    )
    name: Optional[BlockDocumentFilterName] = Field(
        default=None, description="Filter criteria for `BlockDocument.name`"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class WorkQueueFilterId(PrefectFilterBaseModel):
    """Filter by `WorkQueue.id`."""

    any_: Optional[list[UUID]] = Field(
        default=None,
        description="A list of work queue ids to include",
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class WorkQueueFilterName(PrefectFilterBaseModel):
    """Filter by `WorkQueue.name`."""

    any_: Optional[list[str]] = Field(
        default=None,
        description="A list of work queue names to include",
        examples=[["wq-1", "wq-2"]],
    )

    startswith_: Optional[list[str]] = Field(
        default=None,
        description=(
            "A list of case-insensitive starts-with matches. For example, "
            " passing 'marvin' will match "
            "'marvin', and 'Marvin-robot', but not 'sad-marvin'."
        ),
        examples=[["marvin", "Marvin-robot"]],
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class WorkQueueFilter(PrefectOperatorFilterBaseModel):
    """Filter work queues. Only work queues matching all criteria will be
    returned"""

    id: Optional[WorkQueueFilterId] = Field(
        default=None, description="Filter criteria for `WorkQueue.id`"
    )

    name: Optional[WorkQueueFilterName] = Field(
        default=None, description="Filter criteria for `WorkQueue.name`"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class WorkPoolFilterId(PrefectFilterBaseModel):
    """Filter by `WorkPool.id`."""

    any_: Optional[list[UUID]] = Field(
        default=None, description="A list of work pool ids to include"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class WorkPoolFilterName(PrefectFilterBaseModel):
    """Filter by `WorkPool.name`."""

    any_: Optional[list[str]] = Field(
        default=None, description="A list of work pool names to include"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class WorkPoolFilterType(PrefectFilterBaseModel):
    """Filter by `WorkPool.type`."""

    any_: Optional[list[str]] = Field(
        default=None, description="A list of work pool types to include"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class WorkPoolFilter(PrefectOperatorFilterBaseModel):
    """Filter work pools. Only work pools matching all criteria will be returned"""

    id: Optional[WorkPoolFilterId] = Field(
        default=None, description="Filter criteria for `WorkPool.id`"
    )
    name: Optional[WorkPoolFilterName] = Field(
        default=None, description="Filter criteria for `WorkPool.name`"
    )
    type: Optional[WorkPoolFilterType] = Field(
        default=None, description="Filter criteria for `WorkPool.type`"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class WorkerFilterWorkPoolId(PrefectFilterBaseModel):
    """Filter by `Worker.worker_config_id`."""

    any_: Optional[list[UUID]] = Field(
        default=None, description="A list of work pool ids to include"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class WorkerFilterStatus(PrefectFilterBaseModel):
    """Filter by `Worker.status`."""

    any_: Optional[list[schemas.statuses.WorkerStatus]] = Field(
        default=None, description="A list of worker statuses to include"
    )
    not_any_: Optional[list[schemas.statuses.WorkerStatus]] = Field(
        default=None, description="A list of worker statuses to exclude"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class WorkerFilterLastHeartbeatTime(PrefectFilterBaseModel):
    """Filter by `Worker.last_heartbeat_time`."""

    before_: Optional[DateTime] = Field(
        default=None,
        description=(
            "Only include processes whose last heartbeat was at or before this time"
        ),
    )
    after_: Optional[DateTime] = Field(
        default=None,
        description=(
            "Only include processes whose last heartbeat was at or after this time"
        ),
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class WorkerFilter(PrefectOperatorFilterBaseModel):
    """Filter by `Worker.last_heartbeat_time`."""

    # worker_config_id: Optional[WorkerFilterWorkPoolId] = Field(
    #     default=None, description="Filter criteria for `Worker.worker_config_id`"
    # )

    last_heartbeat_time: Optional[WorkerFilterLastHeartbeatTime] = Field(
        default=None,
        description="Filter criteria for `Worker.last_heartbeat_time`",
    )

    status: Optional[WorkerFilterStatus] = Field(
        default=None, description="Filter criteria for `Worker.status`"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class ArtifactFilterId(PrefectFilterBaseModel):
    """Filter by `Artifact.id`."""

    any_: Optional[list[UUID]] = Field(
        default=None, description="A list of artifact ids to include"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class ArtifactFilterKey(PrefectFilterBaseModel):
    """Filter by `Artifact.key`."""

    any_: Optional[list[str]] = Field(
        default=None, description="A list of artifact keys to include"
    )

    like_: Optional[str] = Field(
        default=None,
        description=(
            "A string to match artifact keys against. This can include "
            "SQL wildcard characters like `%` and `_`."
        ),
        examples=["my-artifact-%"],
    )

    exists_: Optional[bool] = Field(
        default=None,
        description=(
            "If `true`, only include artifacts with a non-null key. If `false`, "
            "only include artifacts with a null key."
        ),
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class ArtifactFilterFlowRunId(PrefectFilterBaseModel):
    """Filter by `Artifact.flow_run_id`."""

    any_: Optional[list[UUID]] = Field(
        default=None, description="A list of flow run IDs to include"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class ArtifactFilterTaskRunId(PrefectFilterBaseModel):
    """Filter by `Artifact.task_run_id`."""

    any_: Optional[list[UUID]] = Field(
        default=None, description="A list of task run IDs to include"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class ArtifactFilterType(PrefectFilterBaseModel):
    """Filter by `Artifact.type`."""

    any_: Optional[list[str]] = Field(
        default=None, description="A list of artifact types to include"
    )
    not_any_: Optional[list[str]] = Field(
        default=None, description="A list of artifact types to exclude"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class ArtifactFilter(PrefectOperatorFilterBaseModel):
    """Filter artifacts. Only artifacts matching all criteria will be returned"""

    id: Optional[ArtifactFilterId] = Field(
        default=None, description="Filter criteria for `Artifact.id`"
    )
    key: Optional[ArtifactFilterKey] = Field(
        default=None, description="Filter criteria for `Artifact.key`"
    )
    flow_run_id: Optional[ArtifactFilterFlowRunId] = Field(
        default=None, description="Filter criteria for `Artifact.flow_run_id`"
    )
    task_run_id: Optional[ArtifactFilterTaskRunId] = Field(
        default=None, description="Filter criteria for `Artifact.task_run_id`"
    )
    type: Optional[ArtifactFilterType] = Field(
        default=None, description="Filter criteria for `Artifact.type`"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class ArtifactCollectionFilterLatestId(PrefectFilterBaseModel):
    """Filter by `ArtifactCollection.latest_id`."""

    any_: Optional[list[UUID]] = Field(
        default=None, description="A list of artifact ids to include"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class ArtifactCollectionFilterKey(PrefectFilterBaseModel):
    """Filter by `ArtifactCollection.key`."""

    any_: Optional[list[str]] = Field(
        default=None, description="A list of artifact keys to include"
    )

    like_: Optional[str] = Field(
        default=None,
        description=(
            "A string to match artifact keys against. This can include "
            "SQL wildcard characters like `%` and `_`."
        ),
        examples=["my-artifact-%"],
    )

    exists_: Optional[bool] = Field(
        default=None,
        description=(
            "If `true`, only include artifacts with a non-null key. If `false`, "
            "only include artifacts with a null key. Should return all rows in "
            "the ArtifactCollection table if specified."
        ),
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class ArtifactCollectionFilterFlowRunId(PrefectFilterBaseModel):
    """Filter by `ArtifactCollection.flow_run_id`."""

    any_: Optional[list[UUID]] = Field(
        default=None, description="A list of flow run IDs to include"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class ArtifactCollectionFilterTaskRunId(PrefectFilterBaseModel):
    """Filter by `ArtifactCollection.task_run_id`."""

    any_: Optional[list[UUID]] = Field(
        default=None, description="A list of task run IDs to include"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class ArtifactCollectionFilterType(PrefectFilterBaseModel):
    """Filter by `ArtifactCollection.type`."""

    any_: Optional[list[str]] = Field(
        default=None, description="A list of artifact types to include"
    )
    not_any_: Optional[list[str]] = Field(
        default=None, description="A list of artifact types to exclude"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class ArtifactCollectionFilter(PrefectOperatorFilterBaseModel):
    """Filter artifact collections. Only artifact collections matching all criteria will be returned"""

    latest_id: Optional[ArtifactCollectionFilterLatestId] = Field(
        default=None, description="Filter criteria for `Artifact.id`"
    )
    key: Optional[ArtifactCollectionFilterKey] = Field(
        default=None, description="Filter criteria for `Artifact.key`"
    )
    flow_run_id: Optional[ArtifactCollectionFilterFlowRunId] = Field(
        default=None, description="Filter criteria for `Artifact.flow_run_id`"
    )
    task_run_id: Optional[ArtifactCollectionFilterTaskRunId] = Field(
        default=None, description="Filter criteria for `Artifact.task_run_id`"
    )
    type: Optional[ArtifactCollectionFilterType] = Field(
        default=None, description="Filter criteria for `Artifact.type`"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class VariableFilterId(PrefectFilterBaseModel):
    """Filter by `Variable.id`."""

    any_: Optional[list[UUID]] = Field(
        default=None, description="A list of variable ids to include"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class VariableFilterName(PrefectFilterBaseModel):
    """Filter by `Variable.name`."""

    any_: Optional[list[str]] = Field(
        default=None, description="A list of variables names to include"
    )
    like_: Optional[str] = Field(
        default=None,
        description=(
            "A string to match variable names against. This can include "
            "SQL wildcard characters like `%` and `_`."
        ),
        examples=["my_variable_%"],
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class VariableFilterTags(PrefectOperatorFilterBaseModel):
    """Filter by `Variable.tags`."""

    all_: Optional[list[str]] = Field(
        default=None,
        examples=[["tag-1", "tag-2"]],
        description=(
            "A list of tags. Variables will be returned only if their tags are a"
            " superset of the list"
        ),
    )
    is_null_: Optional[bool] = Field(
        default=None, description="If true, only include Variables without tags"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass


class VariableFilter(PrefectOperatorFilterBaseModel):
    """Filter variables. Only variables matching all criteria will be returned"""

    id: Optional[VariableFilterId] = Field(
        default=None, description="Filter criteria for `Variable.id`"
    )
    name: Optional[VariableFilterName] = Field(
        default=None, description="Filter criteria for `Variable.name`"
    )
    tags: Optional[VariableFilterTags] = Field(
        default=None, description="Filter criteria for `Variable.tags`"
    )

    def _get_filter_list(
        self, db: "PrefectDBInterface"
    ) -> Iterable[sa.ColumnExpressionArgument[bool]]:
        pass
