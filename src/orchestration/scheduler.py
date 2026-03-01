"""Pipeline scheduler for DAG execution.

Manages DAG scheduling, triggering, and execution history
in the style of Apache Airflow's scheduler.
"""

import time
from enum import Enum
from typing import Any

from src.orchestration.dag import DAG


class ScheduleState(Enum):
    ACTIVE = "active"
    PAUSED = "paused"


class Scheduler:
    """Manages DAG scheduling and execution."""

    def __init__(self):
        self._dags: dict[str, DAG] = {}
        self._dag_states: dict[str, ScheduleState] = {}
        self._execution_log: list[dict] = []
        self._trigger_count = 0

    def register_dag(self, dag: DAG) -> None:
        self._dags[dag.dag_id] = dag
        self._dag_states[dag.dag_id] = ScheduleState.ACTIVE

    def unregister_dag(self, dag_id: str) -> None:
        self._dags.pop(dag_id, None)
        self._dag_states.pop(dag_id, None)

    def pause_dag(self, dag_id: str) -> None:
        if dag_id in self._dag_states:
            self._dag_states[dag_id] = ScheduleState.PAUSED

    def resume_dag(self, dag_id: str) -> None:
        if dag_id in self._dag_states:
            self._dag_states[dag_id] = ScheduleState.ACTIVE

    def trigger(self, dag_id: str, **kwargs) -> dict | None:
        dag = self._dags.get(dag_id)
        if dag is None:
            raise ValueError(f"DAG '{dag_id}' not registered")

        state = self._dag_states.get(dag_id)
        if state == ScheduleState.PAUSED:
            return None

        dag.reset()
        self._trigger_count += 1

        result = dag.run(**kwargs)

        self._execution_log.append({
            "trigger_id": self._trigger_count,
            "dag_id": dag_id,
            "timestamp": time.time(),
            "result": result,
        })

        return result

    def trigger_all_active(self, **kwargs) -> list[dict]:
        results = []
        for dag_id, state in self._dag_states.items():
            if state == ScheduleState.ACTIVE:
                result = self.trigger(dag_id, **kwargs)
                if result:
                    results.append(result)
        return results

    def get_dag(self, dag_id: str) -> DAG | None:
        return self._dags.get(dag_id)

    def list_dags(self) -> list[dict]:
        result = []
        for dag_id, dag in self._dags.items():
            result.append({
                "dag_id": dag_id,
                "schedule": dag.schedule,
                "state": self._dag_states[dag_id].value,
                "tasks": dag.task_count,
                "runs": dag.run_count,
            })
        return result

    @property
    def dag_count(self) -> int:
        return len(self._dags)

    @property
    def trigger_count(self) -> int:
        return self._trigger_count

    def execution_history(self, dag_id: str | None = None,
                          limit: int = 10) -> list[dict]:
        log = self._execution_log
        if dag_id:
            log = [e for e in log if e["dag_id"] == dag_id]
        return log[-limit:]

    def metrics(self) -> dict:
        return {
            "registered_dags": self.dag_count,
            "active_dags": sum(
                1 for s in self._dag_states.values()
                if s == ScheduleState.ACTIVE
            ),
            "paused_dags": sum(
                1 for s in self._dag_states.values()
                if s == ScheduleState.PAUSED
            ),
            "total_triggers": self._trigger_count,
            "execution_log_size": len(self._execution_log),
        }

    def __repr__(self) -> str:
        return (
            f"Scheduler(dags={self.dag_count}, "
            f"triggers={self._trigger_count})"
        )
