"""Tests for the Runner module."""

import time
import pytest

from taskrunner.dag import DAG
from taskrunner.task import Task, TaskStatus
from taskrunner.runner import Runner, RunnerConfig


def make_dag(task_map: dict[str, callable], deps: dict[str, list[str]] | None = None) -> DAG:
    """Helper to build a DAG from name->callable and optional deps."""
    dag = DAG()
    deps = deps or {}
    for name, func in task_map.items():
        dag.add_task(Task(name=name, func=func, dependencies=deps.get(name, [])))
    return dag


class TestRunnerBasic:
    def test_single_task_success(self):
        dag = make_dag({"a": lambda: 42})
        runner = Runner(dag)
        results = runner.run()
        assert results["a"].success
        assert results["a"].result == 42
        assert results["a"].attempts == 1

    def test_multiple_independent_tasks(self):
        dag = make_dag({
            "a": lambda: 1,
            "b": lambda: 2,
            "c": lambda: 3,
        })
        runner = Runner(dag, RunnerConfig(max_workers=2))
        results = runner.run()
        assert all(r.success for r in results.values())
        assert results["a"].result == 1
        assert results["b"].result == 2
        assert results["c"].result == 3

    def test_dependency_order(self):
        execution_order = []

        def record_a():
            execution_order.append("a")
            return "a"

        def record_b():
            execution_order.append("b")
            return "b"

        dag = make_dag(
            {"a": record_a, "b": record_b},
            deps={"b": ["a"]},
        )
        runner = Runner(dag)
        results = runner.run()
        assert results["a"].success
        assert results["b"].success
        assert execution_order == ["a", "b"]

    def test_empty_dag(self):
        dag = DAG()
        runner = Runner(dag)
        results = runner.run()
        assert results == {}


class TestRunnerRetry:
    def test_retry_on_failure_then_success(self):
        call_count = {"count": 0}

        def flaky():
            call_count["count"] += 1
            if call_count["count"] < 3:
                raise RuntimeError("not yet")
            return "ok"

        dag = DAG()
        dag.add_task(Task(name="flaky", func=flaky, max_retries=3, retry_delay=0.01))
        runner = Runner(dag)
        results = runner.run()
        assert results["flaky"].success
        assert results["flaky"].result == "ok"
        assert results["flaky"].attempts == 3

    def test_retry_exhausted(self):
        def always_fail():
            raise ValueError("boom")

        dag = DAG()
        dag.add_task(Task(name="fail", func=always_fail, max_retries=2, retry_delay=0.01))
        runner = Runner(dag)
        results = runner.run()
        assert results["fail"].status == TaskStatus.FAILED
        assert results["fail"].attempts == 3
        assert isinstance(results["fail"].error, ValueError)

    def test_no_retry_by_default(self):
        def fail_once():
            raise RuntimeError("oops")

        dag = DAG()
        dag.add_task(Task(name="fail", func=fail_once))
        runner = Runner(dag, RunnerConfig(default_max_retries=0))
        results = runner.run()
        assert results["fail"].status == TaskStatus.FAILED
        assert results["fail"].attempts == 1


class TestRunnerFailFast:
    def test_fail_fast_cancels_remaining(self):
        call_log = []

        def slow_a():
            time.sleep(0.1)
            call_log.append("a")
            return "a"

        def fail_b():
            call_log.append("b")
            raise RuntimeError("fail")

        def slow_c():
            time.sleep(0.2)
            call_log.append("c")
            return "c"

        dag = make_dag({"a": slow_a, "b": fail_b, "c": slow_c})
        runner = Runner(dag, RunnerConfig(fail_fast=True))
        results = runner.run()
        assert results["b"].status == TaskStatus.FAILED
        # c should be skipped since it's in the same layer as b and fail_fast is on
        assert results["c"].status == TaskStatus.SKIPPED


class TestRunnerCallbacks:
    def test_on_task_start_callback(self):
        started = []
        dag = make_dag({"a": lambda: 1, "b": lambda: 2})
        config = RunnerConfig(on_task_start=lambda name: started.append(name))
        runner = Runner(dag, config)
        runner.run()
        assert set(started) == {"a", "b"}

    def test_on_task_complete_callback(self):
        completed = []
        dag = make_dag({"a": lambda: 1})
        config = RunnerConfig(on_task_complete=lambda r: completed.append(r))
        runner = Runner(dag, config)
        runner.run()
        assert len(completed) == 1
        assert completed[0].success


class TestRunnerDuration:
    def test_duration_recorded(self):
        def slow():
            time.sleep(0.05)
            return "done"

        dag = make_dag({"a": slow})
        runner = Runner(dag)
        results = runner.run()
        assert results["a"].success
        assert results["a"].duration_seconds >= 0.04


class TestRunnerBackoff:
    def test_exponential_backoff_timing(self):
        """Verify retries use exponential backoff (delay * multiplier^attempt)."""
        call_times = []

        def always_fail():
            call_times.append(time.monotonic())
            raise RuntimeError("fail")

        dag = DAG()
        dag.add_task(Task(name="f", func=always_fail, max_retries=3, retry_delay=0.05))
        config = RunnerConfig(backoff_multiplier=2.0)
        runner = Runner(dag, config)
        runner.run()

        # Should have 4 attempts total (1 initial + 3 retries)
        assert len(call_times) == 4
        # Check gaps between retries are roughly: 0.05, 0.1, 0.2
        gaps = [call_times[i + 1] - call_times[i] for i in range(len(call_times) - 1)]
        assert gaps[0] >= 0.04  # ~0.05s
        assert gaps[1] >= 0.08  # ~0.1s
        assert gaps[2] >= 0.15  # ~0.2s
