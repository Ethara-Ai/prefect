"""
Utilities for working with Flow.visualize()
"""

from collections.abc import Coroutine
from functools import partial
from typing import Any, Literal, Optional, Union, overload

import graphviz  # type: ignore  # no typing stubs available
from typing_extensions import Self

from prefect._internal.concurrency.api import from_async


class FlowVisualizationError(Exception):
    pass


class VisualizationUnsupportedError(Exception):
    pass


class TaskVizTrackerState:
    current: Optional["TaskVizTracker"] = None


class GraphvizImportError(Exception):
    pass


class GraphvizExecutableNotFoundError(Exception):
    pass


def get_task_viz_tracker() -> Optional["TaskVizTracker"]:
    pass


@overload
def track_viz_task(
    is_async: Literal[True],
    task_name: str,
    parameters: dict[str, Any],
    viz_return_value: Optional[Any] = None,
) -> Coroutine[Any, Any, Any]: ...


@overload
def track_viz_task(
    is_async: Literal[False],
    task_name: str,
    parameters: dict[str, Any],
    viz_return_value: Optional[Any] = None,
) -> Any: ...


def track_viz_task(
    is_async: bool,
    task_name: str,
    parameters: dict[str, Any],
    viz_return_value: Optional[Any] = None,
) -> Union[Coroutine[Any, Any, Any], Any]:
    """Return a result if sync otherwise return a coroutine that returns the result"""
    pass


def _track_viz_task(
    task_name: str,
    parameters: dict[str, Any],
    viz_return_value: Optional[Any] = None,
) -> Any:
    pass


class VizTask:
    def __init__(
        self,
        name: str,
        upstream_tasks: Optional[list["VizTask"]] = None,
    ):
        self.name = name
        self.upstream_tasks: list[VizTask] = upstream_tasks if upstream_tasks else []


class TaskVizTracker:
    def __init__(self):
        self.tasks: list[VizTask] = []
        self.dynamic_task_counter: dict[str, int] = {}
        self.object_id_to_task: dict[int, VizTask] = {}

    def add_task(self, task: VizTask) -> None:
        pass

    def __enter__(self) -> Self:
        pass

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        pass

    def link_viz_return_value_to_viz_task(
        self, viz_return_value: Any, viz_task: VizTask
    ) -> None:
        """
        We cannot track booleans, Ellipsis, None, NotImplemented, or the integers from -5 to 256
        because they are singletons.
        """
        pass


def build_task_dependencies(task_run_tracker: TaskVizTracker) -> graphviz.Digraph:
    """
    Constructs a Graphviz directed graph object that represents the dependencies
    between tasks in the given TaskVizTracker.

    Parameters:
    - task_run_tracker (TaskVizTracker): An object containing tasks and their
      dependencies.

    Returns:
    - graphviz.Digraph: A directed graph object depicting the relationships and
      dependencies between tasks.

    Raises:
    - GraphvizImportError: If there's an ImportError related to graphviz.
    - FlowVisualizationError: If there's any other error during the visualization
      process or if return values of tasks are directly accessed without
      specifying a `viz_return_value`.
    """
    pass


def visualize_task_dependencies(graph: graphviz.Digraph, flow_run_name: str) -> None:
    """
    Renders and displays a Graphviz directed graph representing task dependencies.

    The graph is rendered in PNG format and saved with the name specified by
    flow_run_name. After rendering, the visualization is opened and displayed.

    Parameters:
    - graph (graphviz.Digraph): The directed graph object to visualize.
    - flow_run_name (str): The name to use when saving the rendered graph image.

    Raises:
    - GraphvizExecutableNotFoundError: If Graphviz isn't found on the system.
    - FlowVisualizationError: If there's any other error during the visualization
      process or if return values of tasks are directly accessed without
      specifying a `viz_return_value`.
    """
    pass
