"""Airflow-style DAG (Directed Acyclic Graph) definitions.

Provides task dependency management, execution ordering,
and state tracking for pipeline orchestration.
"""

import time
from enum import Enum
from typing import Any, Callable


class TaskStatus(Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    SKIPPED = "skipped"


class Task:
    """A single executable unit within a DAG."""

    def __init__(self, task_id: str,
                 callable_fn: Callable[..., Any] | None = None,
                 retries: int = 0):
        self.task_id = task_id
        self._callable = callable_fn
        self._retries = retries
        self._upstream: list[str] = []
        self._downstream: list[str] = []
        self.status = TaskStatus.PENDING
        self.result: Any = None
        self.error: str | None = None
        self.started_at: float | None = None
        self.completed_at: float | None = None
        self.attempts = 0

    def set_upstream(self, task: "Task") -> None:
        if task.task_id not in self._upstream:
            self._upstream.append(task.task_id)
        if self.task_id not in task._downstream:
            task._downstream.append(self.task_id)

    def set_downstream(self, task: "Task") -> None:
        if task.task_id not in self._downstream:
            self._downstream.append(task.task_id)
        if self.task_id not in task._upstream:
            task._upstream.append(self.task_id)

    def execute(self, **kwargs) -> Any:
        self.status = TaskStatus.RUNNING
        self.started_at = time.time()
        self.attempts += 1

        try:
            if self._callable:
                self.result = self._callable(**kwargs)
            self.status = TaskStatus.SUCCESS
            self.completed_at = time.time()
            return self.result
        except Exception as e:
            if self.attempts <= self._retries:
                return self.execute(**kwargs)
            self.status = TaskStatus.FAILED
            self.completed_at = time.time()
            self.error = str(e)
            raise

    def reset(self) -> None:
        self.status = TaskStatus.PENDING
        self.result = None
        self.error = None
        self.started_at = None
        self.completed_at = None
        self.attempts = 0

    @property
    def upstream(self) -> list[str]:
        return list(self._upstream)

    @property
    def downstream(self) -> list[str]:
        return list(self._downstream)

    @property
    def duration_seconds(self) -> float | None:
        if self.started_at and self.completed_at:
            return self.completed_at - self.started_at
        return None

    def to_dict(self) -> dict:
        return {
            "task_id": self.task_id,
            "status": self.status.value,
            "upstream": self._upstream,
            "downstream": self._downstream,
            "attempts": self.attempts,
            "duration_seconds": self.duration_seconds,
            "error": self.error,
        }

    def __rshift__(self, other: "Task") -> "Task":
        self.set_downstream(other)
        return other

    def __lshift__(self, other: "Task") -> "Task":
        self.set_upstream(other)
        return other

    def __repr__(self) -> str:
        return f"Task({self.task_id}, status={self.status.value})"


class DAG:
    """A Directed Acyclic Graph of tasks with dependency resolution."""

    def __init__(self, dag_id: str, schedule: str | None = None,
                 description: str = ""):
        self.dag_id = dag_id
        self.schedule = schedule
        self.description = description
        self._tasks: dict[str, Task] = {}
        self._runs: list[dict] = []

    def add_task(self, task: Task) -> None:
        self._tasks[task.task_id] = task

    def get_task(self, task_id: str) -> Task | None:
        return self._tasks.get(task_id)

    def execution_order(self) -> list[str]:
        in_degree: dict[str, int] = {tid: 0 for tid in self._tasks}
        for task in self._tasks.values():
            for downstream_id in task.downstream:
                if downstream_id in in_degree:
                    in_degree[downstream_id] += 1

        queue = [tid for tid, deg in in_degree.items() if deg == 0]
        order = []

        while queue:
            queue.sort()
            tid = queue.pop(0)
            order.append(tid)
            task = self._tasks[tid]
            for downstream_id in task.downstream:
                if downstream_id in in_degree:
                    in_degree[downstream_id] -= 1
                    if in_degree[downstream_id] == 0:
                        queue.append(downstream_id)

        if len(order) != len(self._tasks):
            raise ValueError(f"DAG '{self.dag_id}' contains a cycle")

        return order

    def run(self, **kwargs) -> dict:
        run_id = f"run_{len(self._runs)}"
        start_time = time.time()
        results = {}
        failed = False

        for task_id in self.execution_order():
            task = self._tasks[task_id]

            upstream_failed = any(
                self._tasks[uid].status == TaskStatus.FAILED
                for uid in task.upstream
                if uid in self._tasks
            )

            if upstream_failed:
                task.status = TaskStatus.SKIPPED
                continue

            try:
                result = task.execute(**kwargs)
                results[task_id] = result
            except Exception:
                failed = True
                results[task_id] = task.error

        run_record = {
            "run_id": run_id,
            "dag_id": self.dag_id,
            "started_at": start_time,
            "completed_at": time.time(),
            "status": "failed" if failed else "success",
            "task_results": {
                tid: t.status.value for tid, t in self._tasks.items()
            },
        }
        self._runs.append(run_record)
        return run_record

    def reset(self) -> None:
        for task in self._tasks.values():
            task.reset()

    @property
    def task_count(self) -> int:
        return len(self._tasks)

    @property
    def run_count(self) -> int:
        return len(self._runs)

    def task_ids(self) -> list[str]:
        return list(self._tasks.keys())

    def to_dict(self) -> dict:
        return {
            "dag_id": self.dag_id,
            "schedule": self.schedule,
            "description": self.description,
            "tasks": {tid: t.to_dict() for tid, t in self._tasks.items()},
            "execution_order": self.execution_order(),
            "runs": len(self._runs),
        }

    def __repr__(self) -> str:
        return (
            f"DAG({self.dag_id}, tasks={self.task_count}, "
            f"runs={self.run_count})"
        )
