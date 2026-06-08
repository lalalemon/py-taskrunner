"""Directed Acyclic Graph for task dependency management."""

from __future__ import annotations

from collections import defaultdict, deque
from typing import Dict, Iterator, List, Set

from taskrunner.task import Task


class CycleError(Exception):
    """Raised when a dependency cycle is detected in the DAG."""

    def __init__(self, cycle: List[str]) -> None:
        self.cycle = cycle
        path = " → ".join(cycle)
        super().__init__(f"Dependency cycle detected: {path}")


class MissingTaskError(Exception):
    """Raised when referencing a task that doesn't exist in the DAG."""

    def __init__(self, task_name: str) -> None:
        self.task_name = task_name
        super().__init__(f"Task '{task_name}' not found in DAG")


class DAG:
    """Directed Acyclic Graph for managing task dependencies.

    Supports adding tasks, declaring dependencies, topological sorting,
    and cycle detection.
    """

    def __init__(self) -> None:
        self._tasks: Dict[str, Task] = {}
        # adjacency list: task_name -> set of tasks that depend on it
        self._dependents: Dict[str, Set[str]] = defaultdict(set)
        # reverse adjacency: task_name -> set of tasks it depends on
        self._dependencies: Dict[str, Set[str]] = defaultdict(set)

    @property
    def tasks(self) -> Dict[str, Task]:
        """Return a copy of all tasks in the DAG."""
        return dict(self._tasks)

    @property
    def task_names(self) -> List[str]:
        """Return all task names."""
        return list(self._tasks.keys())

    def add_task(self, task: Task) -> None:
        """Add a task to the DAG.

        Args:
            task: The Task to add. Its name must be unique.

        Raises:
            ValueError: If a task with the same name already exists.
        """
        if task.name in self._tasks:
            raise ValueError(f"Task '{task.name}' already exists in DAG")
        self._tasks[task.name] = task
        # register dependencies declared on the task object
        for dep_name in task.dependencies:
            if dep_name not in self._tasks:
                # auto-register dependency reference (will fail at sort if missing)
                pass
            self._dependencies[task.name].add(dep_name)
            self._dependents[dep_name].add(task.name)

    def add_dependency(self, task_name: str, depends_on: str) -> None:
        """Declare that `task_name` depends on `depends_on`.

        Args:
            task_name: The dependent task.
            depends_on: The task that must complete first.

        Raises:
            MissingTaskError: If either task doesn't exist.
        """
        if task_name not in self._tasks:
            raise MissingTaskError(task_name)
        if depends_on not in self._tasks:
            raise MissingTaskError(depends_on)
        if task_name == depends_on:
            raise CycleError([task_name, task_name])
        self._dependencies[task_name].add(depends_on)
        self._dependents[depends_on].add(task_name)

    def get_dependencies(self, task_name: str) -> Set[str]:
        """Get the set of task names that `task_name` depends on."""
        if task_name not in self._tasks:
            raise MissingTaskError(task_name)
        return set(self._dependencies.get(task_name, set()))

    def get_dependents(self, task_name: str) -> Set[str]:
        """Get the set of task names that depend on `task_name`."""
        if task_name not in self._tasks:
            raise MissingTaskError(task_name)
        return set(self._dependents.get(task_name, set()))

    def get_task(self, task_name: str) -> Task:
        """Get a task by name.

        Raises:
            MissingTaskError: If the task doesn't exist.
        """
        if task_name not in self._tasks:
            raise MissingTaskError(task_name)
        return self._tasks[task_name]

    def roots(self) -> List[str]:
        """Return tasks with no dependencies (entry points)."""
        return [
            name for name in self._tasks
            if not self._dependencies.get(name)
        ]

    def topological_sort(self) -> List[str]:
        """Return tasks in topological order (Kahn's algorithm).

        Raises:
            CycleError: If a dependency cycle exists.
        """
        if not self._tasks:
            return []

        # validate all dependencies exist
        for task_name, deps in self._dependencies.items():
            for dep in deps:
                if dep not in self._tasks:
                    raise MissingTaskError(dep)

        # Kahn's algorithm
        in_degree: Dict[str, int] = {name: 0 for name in self._tasks}
        for name in self._tasks:
            for dep in self._dependencies.get(name, set()):
                in_degree[name] += 1

        queue: deque[str] = deque(
            name for name, deg in in_degree.items() if deg == 0
        )
        result: List[str] = []

        while queue:
            current = queue.popleft()
            result.append(current)
            for dependent in self._dependents.get(current, set()):
                in_degree[dependent] -= 1
                if in_degree[dependent] == 0:
                    queue.append(dependent)

        if len(result) != len(self._tasks):
            # find and report the cycle
            remaining = set(self._tasks) - set(result)
            raise CycleError(list(remaining)[:5] + [list(remaining)[0]])

        return result

    def execution_layers(self) -> List[List[str]]:
        """Return tasks grouped by execution layer (parallelizable groups).

        Layer 0 = tasks with no dependencies (can run in parallel).
        Layer 1 = tasks that only depend on layer-0 tasks, etc.

        Raises:
            CycleError: If a dependency cycle exists.
        """
        if not self._tasks:
            return []

        sorted_tasks = self.topological_sort()
        layers: Dict[str, int] = {}

        for name in sorted_tasks:
            deps = self._dependencies.get(name, set())
            if not deps:
                layers[name] = 0
            else:
                layers[name] = max(layers[d] for d in deps) + 1

        max_layer = max(layers.values()) if layers else 0
        result: List[List[str]] = [[] for _ in range(max_layer + 1)]
        for name, layer in layers.items():
            result[layer].append(name)
        return result

    def __contains__(self, task_name: str) -> bool:
        return task_name in self._tasks

    def __len__(self) -> int:
        return len(self._tasks)

    def __iter__(self) -> Iterator[str]:
        return iter(self._tasks)

    def __repr__(self) -> str:
        return f"DAG(tasks={len(self._tasks)}, edges={sum(len(d) for d in self._dependencies.values())})"
