"""Task runner with parallel execution, retries, and exponential backoff."""

from __future__ import annotations

import logging
import time
from concurrent.futures import Future, ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional

from taskrunner.dag import DAG, CycleError
from taskrunner.task import Task, TaskResult, TaskStatus

logger = logging.getLogger(__name__)


@dataclass
class RunnerConfig:
    """Configuration for the task runner.

    Attributes:
        max_workers: Maximum number of concurrent threads.
        default_max_retries: Default retry count for tasks without explicit config.
        default_retry_delay: Default base delay for retries (seconds).
        backoff_multiplier: Multiplier for exponential backoff (delay * multiplier^attempt).
        fail_fast: If True, cancel remaining tasks on first failure.
        on_task_start: Callback fired when a task starts.
        on_task_complete: Callback fired when a task finishes (success or failure).
    """

    max_workers: int = 4
    default_max_retries: int = 0
    default_retry_delay: float = 1.0
    backoff_multiplier: float = 2.0
    fail_fast: bool = False
    on_task_start: Optional[Callable[[str], None]] = None
    on_task_complete: Optional[Callable[[TaskResult], None]] = None


class Runner:
    """Execute a DAG of tasks with parallel execution and retry support.

    Uses a ThreadPoolExecutor to run independent tasks concurrently.
    Respects task dependency ordering via topological sort with layered execution.

    Args:
        dag: The DAG to execute.
        config: Runner configuration.
    """

    def __init__(self, dag: DAG, config: Optional[RunnerConfig] = None) -> None:
        self.dag = dag
        self.config = config or RunnerConfig()
        self._results: Dict[str, TaskResult] = {}
        self._cancelled: bool = False

    @property
    def results(self) -> Dict[str, TaskResult]:
        """Return results of completed tasks."""
        return dict(self._results)

    def run(self) -> Dict[str, TaskResult]:
        """Execute all tasks in the DAG respecting dependencies.

        Returns:
            Dictionary mapping task names to their results.

        Raises:
            CycleError: If the DAG contains a cycle.
        """
        self._results.clear()
        self._cancelled = False

        layers = self.dag.execution_layers()  # raises CycleError if needed

        for layer in layers:
            if self._cancelled:
                # mark remaining tasks as skipped
                for task_name in layer:
                    self._results[task_name] = TaskResult(
                        task_name=task_name,
                        status=TaskStatus.SKIPPED,
                    )
                continue

            layer_results = self._execute_layer(layer)
            self._results.update(layer_results)

            # check for failures
            for result in layer_results.values():
                if result.status == TaskStatus.FAILED and self.config.fail_fast:
                    self._cancelled = True
                    break

        return self._results

    def _execute_layer(self, task_names: List[str]) -> Dict[str, TaskResult]:
        """Execute a set of independent tasks concurrently."""
        if len(task_names) == 1:
            task = self.dag.get_task(task_names[0])
            return {task.name: self._execute_task(task)}

        results: Dict[str, TaskResult] = {}
        with ThreadPoolExecutor(max_workers=self.config.max_workers) as executor:
            future_to_name: Dict[Future[TaskResult], str] = {}
            for name in task_names:
                task = self.dag.get_task(name)
                future = executor.submit(self._execute_task, task)
                future_to_name[future] = name

            for future in as_completed(future_to_name):
                name = future_to_name[future]
                try:
                    results[name] = future.result()
                except Exception as exc:
                    results[name] = TaskResult(
                        task_name=name,
                        status=TaskStatus.FAILED,
                        error=exc,
                    )

        return results

    def _execute_task(self, task: Task) -> TaskResult:
        """Execute a single task with retry logic and exponential backoff."""
        max_retries = task.max_retries or self.config.default_max_retries
        base_delay = task.retry_delay or self.config.default_retry_delay

        if self.config.on_task_start:
            self.config.on_task_start(task.name)

        last_error: Optional[Exception] = None
        for attempt in range(max_retries + 1):
            if self._cancelled:
                return TaskResult(
                    task_name=task.name,
                    status=TaskStatus.SKIPPED,
                    attempts=attempt,
                )

            start_time = time.monotonic()
            try:
                result = task.func()
                duration = time.monotonic() - start_time
                task_result = TaskResult(
                    task_name=task.name,
                    status=TaskStatus.SUCCESS,
                    result=result,
                    attempts=attempt + 1,
                    duration_seconds=duration,
                )
                if self.config.on_task_complete:
                    self.config.on_task_complete(task_result)
                return task_result

            except Exception as exc:
                duration = time.monotonic() - start_time
                last_error = exc
                logger.warning(
                    "Task '%s' failed (attempt %d/%d): %s",
                    task.name,
                    attempt + 1,
                    max_retries + 1,
                    exc,
                )

                if attempt < max_retries:
                    delay = base_delay * (self.config.backoff_multiplier ** attempt)
                    if self.config.on_task_complete:
                        self.config.on_task_complete(
                            TaskResult(
                                task_name=task.name,
                                status=TaskStatus.RETRYING,
                                error=exc,
                                attempts=attempt + 1,
                                duration_seconds=duration,
                            )
                        )
                    time.sleep(delay)

        # all retries exhausted
        task_result = TaskResult(
            task_name=task.name,
            status=TaskStatus.FAILED,
            error=last_error,
            attempts=max_retries + 1,
        )
        if self.config.on_task_complete:
            self.config.on_task_complete(task_result)
        return task_result
