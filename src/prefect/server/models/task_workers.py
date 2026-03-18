import datetime
import time
from collections import defaultdict
from typing import Dict, List, Set

from pydantic import BaseModel
from typing_extensions import TypeAlias

from prefect.types import DateTime
from prefect.types._datetime import now

TaskKey: TypeAlias = str
WorkerId: TypeAlias = str


class TaskWorkerResponse(BaseModel):
    identifier: WorkerId
    task_keys: List[TaskKey]
    timestamp: DateTime


class InMemoryTaskWorkerTracker:
    def __init__(self) -> None:
        self.workers: dict[WorkerId, Set[TaskKey]] = {}
        self.task_keys: Dict[TaskKey, Set[WorkerId]] = defaultdict(set)
        self.worker_timestamps: Dict[WorkerId, float] = {}

    async def observe_worker(
        self,
        task_keys: List[TaskKey],
        worker_id: WorkerId,
    ) -> None:
        pass

    async def forget_worker(
        self,
        worker_id: WorkerId,
    ) -> None:
        pass

    async def get_workers_for_task_keys(
        self,
        task_keys: List[TaskKey],
    ) -> List[TaskWorkerResponse]:
        pass

    async def get_all_workers(self) -> List[TaskWorkerResponse]:
        pass

    def _create_worker_response(self, worker_id: WorkerId) -> TaskWorkerResponse:
        pass

    def reset(self) -> None:
        """Testing utility to reset the state of the task worker tracker"""
        pass


# Global instance of the task worker tracker
task_worker_tracker: InMemoryTaskWorkerTracker = InMemoryTaskWorkerTracker()


# Main utilities to be used in the API layer
async def observe_worker(
    task_keys: List[TaskKey],
    worker_id: WorkerId,
) -> None:
    pass


async def forget_worker(
    worker_id: WorkerId,
) -> None:
    pass


async def get_workers_for_task_keys(
    task_keys: List[TaskKey],
) -> List[TaskWorkerResponse]:
    pass


async def get_all_workers() -> List[TaskWorkerResponse]:
    pass
