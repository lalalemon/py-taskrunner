"""Task dataclass and related types."""

from __future__ import annotations

import enum
from dataclasses import dataclass, field
from typing import Any, Callable, Optional


class TaskStatus(enum.Enum):
    """Status of a task execution."""

    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    SKIPPED = "skipped"
    RETRYING = "retrying"


@dataclass
class TaskResult:
    """Result of a task execution."""

    task_name: str
    status: TaskStatus
    result: Any = None
    error: Optional[Exception] = None
    attempts: int = 0
    duration_seconds: float = 0.0

    @property
    def success(self) -> bool:
        return self.status == TaskStatus.SUCCESS


@dataclass
class Task:
    """A unit of work with optional dependencies and retry configuration.

    Args:
        name: Unique identifier for the task.
        func: Callable that executes the task. Can be sync or async.
        dependencies: List of task names that must complete before this task runs.
        max_retries: Maximum number of retry attempts on failure.
        retry_delay: Base delay in seconds between retries (exponential backoff).
        timeout: Maximum execution time in seconds (None for no limit).
        metadata: Arbitrary metadata attached to the task.
    """

    name: str
    func: Callable[..., Any]
    dependencies: list[str] = field(default_factory=list)
    max_retries: int = 0
    retry_delay: float = 1.0
    timeout: Optional[float] = None
    metadata: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.name:
            raise ValueError("Task name cannot be empty")
        if not callable(self.func):
            raise ValueError(f"Task '{self.name}' func must be callable")
        if self.max_retries < 0:
            raise ValueError(f"Task '{self.name}' max_retries must be >= 0")
        if self.retry_delay < 0:
            raise ValueError(f"Task '{self.name}' retry_delay must be >= 0")

    def __hash__(self) -> int:
        return hash(self.name)

    def __eq__(self, other: object) -> bool:
        if isinstance(other, Task):
            return self.name == other.name
        return NotImplemented
