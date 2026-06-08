"""Tests for the DAG module."""

import pytest

from taskrunner.dag import DAG, CycleError, MissingTaskError
from taskrunner.task import Task


def noop():
    pass


class TestDAGAddTask:
    def test_add_single_task(self):
        dag = DAG()
        task = Task(name="a", func=noop)
        dag.add_task(task)
        assert "a" in dag
        assert len(dag) == 1

    def test_add_multiple_tasks(self):
        dag = DAG()
        dag.add_task(Task(name="a", func=noop))
        dag.add_task(Task(name="b", func=noop))
        dag.add_task(Task(name="c", func=noop))
        assert len(dag) == 3
        assert set(dag) == {"a", "b", "c"}

    def test_duplicate_task_raises(self):
        dag = DAG()
        dag.add_task(Task(name="a", func=noop))
        with pytest.raises(ValueError, match="already exists"):
            dag.add_task(Task(name="a", func=noop))

    def test_task_with_dependencies(self):
        dag = DAG()
        dag.add_task(Task(name="a", func=noop))
        dag.add_task(Task(name="b", func=noop, dependencies=["a"]))
        assert dag.get_dependencies("b") == {"a"}
        assert dag.get_dependents("a") == {"b"}


class TestDAGDependencies:
    def test_add_dependency(self):
        dag = DAG()
        dag.add_task(Task(name="a", func=noop))
        dag.add_task(Task(name="b", func=noop))
        dag.add_dependency("b", "a")
        assert "a" in dag.get_dependencies("b")

    def test_missing_task_dependency_raises(self):
        dag = DAG()
        dag.add_task(Task(name="a", func=noop))
        with pytest.raises(MissingTaskError):
            dag.add_dependency("a", "nonexistent")

    def test_self_dependency_raises(self):
        dag = DAG()
        dag.add_task(Task(name="a", func=noop))
        with pytest.raises(CycleError):
            dag.add_dependency("a", "a")

    def test_roots(self):
        dag = DAG()
        dag.add_task(Task(name="a", func=noop))
        dag.add_task(Task(name="b", func=noop, dependencies=["a"]))
        dag.add_task(Task(name="c", func=noop))
        assert set(dag.roots()) == {"a", "c"}


class TestTopologicalSort:
    def test_empty_dag(self):
        dag = DAG()
        assert dag.topological_sort() == []

    def test_single_task(self):
        dag = DAG()
        dag.add_task(Task(name="a", func=noop))
        assert dag.topological_sort() == ["a"]

    def test_linear_chain(self):
        dag = DAG()
        dag.add_task(Task(name="a", func=noop))
        dag.add_task(Task(name="b", func=noop, dependencies=["a"]))
        dag.add_task(Task(name="c", func=noop, dependencies=["b"]))
        order = dag.topological_sort()
        assert order.index("a") < order.index("b") < order.index("c")

    def test_diamond(self):
        dag = DAG()
        dag.add_task(Task(name="a", func=noop))
        dag.add_task(Task(name="b", func=noop, dependencies=["a"]))
        dag.add_task(Task(name="c", func=noop, dependencies=["a"]))
        dag.add_task(Task(name="d", func=noop, dependencies=["b", "c"]))
        order = dag.topological_sort()
        assert order.index("a") < order.index("b")
        assert order.index("a") < order.index("c")
        assert order.index("b") < order.index("d")
        assert order.index("c") < order.index("d")

    def test_independent_tasks(self):
        dag = DAG()
        dag.add_task(Task(name="a", func=noop))
        dag.add_task(Task(name="b", func=noop))
        dag.add_task(Task(name="c", func=noop))
        order = dag.topological_sort()
        assert set(order) == {"a", "b", "c"}

    def test_cycle_detected(self):
        dag = DAG()
        dag.add_task(Task(name="a", func=noop))
        dag.add_task(Task(name="b", func=noop))
        dag.add_task(Task(name="c", func=noop))
        dag.add_dependency("a", "b")
        dag.add_dependency("b", "c")
        dag.add_dependency("c", "a")
        with pytest.raises(CycleError):
            dag.topological_sort()


class TestExecutionLayers:
    def test_empty_dag(self):
        dag = DAG()
        assert dag.execution_layers() == []

    def test_single_task(self):
        dag = DAG()
        dag.add_task(Task(name="a", func=noop))
        assert dag.execution_layers() == [["a"]]

    def test_independent_tasks_one_layer(self):
        dag = DAG()
        dag.add_task(Task(name="a", func=noop))
        dag.add_task(Task(name="b", func=noop))
        dag.add_task(Task(name="c", func=noop))
        layers = dag.execution_layers()
        assert len(layers) == 1
        assert set(layers[0]) == {"a", "b", "c"}

    def test_linear_chain_layers(self):
        dag = DAG()
        dag.add_task(Task(name="a", func=noop))
        dag.add_task(Task(name="b", func=noop, dependencies=["a"]))
        dag.add_task(Task(name="c", func=noop, dependencies=["b"]))
        layers = dag.execution_layers()
        assert layers == [["a"], ["b"], ["c"]]

    def test_diamond_layers(self):
        dag = DAG()
        dag.add_task(Task(name="a", func=noop))
        dag.add_task(Task(name="b", func=noop, dependencies=["a"]))
        dag.add_task(Task(name="c", func=noop, dependencies=["a"]))
        dag.add_task(Task(name="d", func=noop, dependencies=["b", "c"]))
        layers = dag.execution_layers()
        assert layers[0] == ["a"]
        assert set(layers[1]) == {"b", "c"}
        assert layers[2] == ["d"]


class TestDAGMisc:
    def test_get_task(self):
        dag = DAG()
        task = Task(name="a", func=noop)
        dag.add_task(task)
        assert dag.get_task("a") is task

    def test_get_missing_task_raises(self):
        dag = DAG()
        with pytest.raises(MissingTaskError):
            dag.get_task("nonexistent")

    def test_repr(self):
        dag = DAG()
        dag.add_task(Task(name="a", func=noop))
        dag.add_task(Task(name="b", func=noop, dependencies=["a"]))
        assert "DAG(" in repr(dag)
        assert "tasks=2" in repr(dag)
