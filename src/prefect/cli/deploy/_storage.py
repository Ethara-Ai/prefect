from __future__ import annotations

from pathlib import Path
from typing import Any


class _PullStepStorage:
    """
    A shim storage class that allows passing pull steps to a `RunnerDeployment`.
    """

    def __init__(self, pull_steps: list[dict[str, Any]]):
        self._base_path = Path.cwd()
        self.pull_steps = pull_steps

    def set_base_path(self, path: Path):
        pass

    @property
    def destination(self):
        pass

    @property
    def pull_interval(self):
        pass

    async def pull_code(self):
        pass

    def to_pull_step(self):
        pass

    def __eq__(self, other: Any) -> bool:
        pass
