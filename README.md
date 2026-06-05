# py-taskrunner

[![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-blue.svg)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)
[![Tests](https://img.shields.io/badge/tests-pytest-orange.svg)](#testing)

Lightweight Python task runner with dependency DAG, parallel execution, retries with exponential backoff, and layered scheduling.

## Features

- **Dependency DAG** — declare task dependencies; automatic topological sorting and cycle detection
- **Parallel execution** — independent tasks run concurrently via `ThreadPoolExecutor`
- **Retry with backoff** — configurable retries with exponential backoff per task
- **Layered scheduling** — tasks grouped into parallelizable layers automatically
- **Callbacks** — hooks for task start/complete events
- **Fail-fast mode** — optionally cancel remaining tasks on first failure

## Installation

```bash
pip install py-taskrunner
```

Or install from source:

```bash
git clone https://github.com/lalalemon/py-taskrunner.git
cd py-taskrunner
pip install -e ".[dev]"
```

## Quick Start

```python
from taskrunner import Task, DAG, Runner, RunnerConfig

# Define tasks
def fetch_data():
    return {"users": [1, 2, 3]}

def process_users(data=None):
    return f"processed {data}"

def send_report(data=None):
    return "report sent"

# Build DAG
dag = DAG()
dag.add_task(Task(name="fetch", func=fetch_data))
dag.add_task(Task(name="process", func=process_users, dependencies=["fetch"]))
dag.add_task(Task(name="report", func=send_report, dependencies=["process"]))

# Run
runner = Runner(dag)
results = runner.run()

for name, result in results.items():
    print(f"{name}: {result.status.value} (attempt {result.attempts}, {result.duration_seconds:.2f}s)")
```

## Parallel Execution

Tasks without dependencies (or in the same execution layer) run concurrently:

```python
dag = DAG()
dag.add_task(Task(name="db_query", func=query_db))
dag.add_task(Task(name="api_call", func=call_api))
dag.add_task(Task(name="cache_read", func=read_cache))
dag.add_task(Task(name="merge", func=merge_results, dependencies=["db_query", "api_call", "cache_read"]))

runner = Runner(dag, RunnerConfig(max_workers=4))
results = runner.run()
```

## Retries with Exponential Backoff

```python
def flaky_api():
    # might fail intermittently
    return requests.get("https://api.example.com/data").json()

task = Task(
    name="fetch_api",
    func=flaky_api,
    max_retries=3,        # retry up to 3 times
    retry_delay=1.0,      # base delay of 1 second
)

# Delay progression: 1s → 2s → 4s (with default backoff_multiplier=2.0)
```

## Callbacks

```python
def on_start(name):
    print(f"Starting: {name}")

def on_complete(result):
    print(f"{result.task_name}: {result.status.value}")

config = RunnerConfig(
    on_task_start=on_start,
    on_task_complete=on_complete,
)
runner = Runner(dag, config)
```

## API Reference

### `Task`

| Field | Type | Default | Description |
|---|---|---|---|
| `name` | `str` | required | Unique task identifier |
| `func` | `Callable` | required | Function to execute |
| `dependencies` | `list[str]` | `[]` | Task names this depends on |
| `max_retries` | `int` | `0` | Max retry attempts on failure |
| `retry_delay` | `float` | `1.0` | Base delay between retries (seconds) |
| `timeout` | `float \| None` | `None` | Max execution time |
| `metadata` | `dict` | `{}` | Arbitrary metadata |

### `DAG`

| Method | Description |
|---|---|
| `add_task(task)` | Add a task to the graph |
| `add_dependency(task, depends_on)` | Declare a dependency |
| `topological_sort()` | Return tasks in execution order |
| `execution_layers()` | Group tasks into parallelizable layers |
| `roots()` | Tasks with no dependencies |
| `get_dependencies(name)` | Get dependencies of a task |
| `get_dependents(name)` | Get tasks that depend on a task |

### `RunnerConfig`

| Field | Type | Default | Description |
|---|---|---|---|
| `max_workers` | `int` | `4` | Max concurrent threads |
| `default_max_retries` | `int` | `0` | Fallback retry count |
| `default_retry_delay` | `float` | `1.0` | Fallback retry delay |
| `backoff_multiplier` | `float` | `2.0` | Exponential backoff factor |
| `fail_fast` | `bool` | `False` | Cancel on first failure |
| `on_task_start` | `Callable` | `None` | Callback when task starts |
| `on_task_complete` | `Callable` | `None` | Callback when task finishes |

### `TaskResult`

| Field | Type | Description |
|---|---|---|
| `task_name` | `str` | Name of the task |
| `status` | `TaskStatus` | PENDING, RUNNING, SUCCESS, FAILED, SKIPPED, RETRYING |
| `result` | `Any` | Return value of the function |
| `error` | `Exception \| None` | Exception if failed |
| `attempts` | `int` | Number of attempts made |
| `duration_seconds` | `float` | Total execution time |

## Testing

```bash
pip install -e ".[dev]"
pytest -v
```

## License

[MIT](LICENSE)

<!-- history: 2026-05-21 -->

<!-- history: 2026-05-22 -->

<!-- history: 2026-05-25 -->

<!-- history: 2026-05-26 -->

<!-- history: 2026-05-29 -->

<!-- history: 2026-06-02 -->

<!-- history: 2026-06-03 -->

<!-- history: 2026-06-03 -->

<!-- history: 2026-06-05 -->
