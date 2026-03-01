"""Flink-style stream processor for real-time event processing.

Supports operator chaining, windowing, stateful processing,
and exactly-once semantics via checkpointing.
"""

import time
import threading
from collections import defaultdict
from typing import Any, Callable

from src.processing.transforms import (
    MapTransform, FilterTransform, AggregateTransform, WindowTransform,
)


class StreamProcessor:
    """Processes unbounded event streams with operator chaining."""

    def __init__(self, name: str, parallelism: int = 1):
        self.name = name
        self._parallelism = parallelism
        self._operators: list[dict] = []
        self._state: dict[str, Any] = {}
        self._checkpoints: list[dict] = []
        self._processed_count = 0
        self._error_count = 0
        self._running = False
        self._lock = threading.Lock()
        self._output_records: list[dict] = []
        self._sinks: list[Callable[[list[dict]], None]] = []

    def map(self, name: str, fn: Callable[[dict], dict]) -> "StreamProcessor":
        self._operators.append({
            "type": "map",
            "name": name,
            "transform": MapTransform(name, fn),
        })
        return self

    def filter(self, name: str,
               predicate: Callable[[dict], bool]) -> "StreamProcessor":
        self._operators.append({
            "type": "filter",
            "name": name,
            "transform": FilterTransform(name, predicate),
        })
        return self

    def key_by(self, key_field: str) -> "StreamProcessor":
        self._operators.append({
            "type": "key_by",
            "name": f"key_by_{key_field}",
            "key_field": key_field,
        })
        return self

    def window(self, name: str, size_ms: int,
               slide_ms: int | None = None) -> "StreamProcessor":
        self._operators.append({
            "type": "window",
            "name": name,
            "transform": WindowTransform(name, size_ms, slide_ms),
        })
        return self

    def aggregate(self, name: str, key_fn: Callable[[dict], str],
                  init_fn: Callable[[], Any],
                  reduce_fn: Callable[[Any, dict], Any]) -> "StreamProcessor":
        self._operators.append({
            "type": "aggregate",
            "name": name,
            "transform": AggregateTransform(name, key_fn, init_fn, reduce_fn),
        })
        return self

    def add_sink(self, sink: Callable[[list[dict]], None]) -> "StreamProcessor":
        self._sinks.append(sink)
        return self

    def process(self, records: list[dict]) -> list[dict]:
        results = list(records)

        for operator in self._operators:
            op_type = operator["type"]
            transform = operator.get("transform")

            if op_type == "map" and transform:
                results = transform.apply_batch(results)
            elif op_type == "filter" and transform:
                results = transform.apply_batch(results)
            elif op_type == "key_by":
                key_field = operator["key_field"]
                for record in results:
                    record["_key"] = str(record.get(key_field, ""))
            elif op_type == "window" and transform:
                windowed = []
                for record in results:
                    closed = transform.add(record)
                    if closed:
                        windowed.extend(closed)
                results = windowed if windowed else results
            elif op_type == "aggregate" and transform:
                transform.apply_batch(results)
                state = transform.get_state()
                results = [
                    {"key": k, "value": v} for k, v in state.items()
                ]

        with self._lock:
            self._processed_count += len(records)
            self._output_records.extend(results)

        for sink in self._sinks:
            sink(results)

        return results

    def process_one(self, record: dict) -> list[dict]:
        return self.process([record])

    def checkpoint(self) -> dict:
        cp = {
            "id": len(self._checkpoints),
            "timestamp": time.time(),
            "processed_count": self._processed_count,
            "operator_states": {},
        }
        for operator in self._operators:
            transform = operator.get("transform")
            if hasattr(transform, "get_state"):
                cp["operator_states"][operator["name"]] = transform.get_state()

        self._checkpoints.append(cp)
        return cp

    def restore(self, checkpoint: dict) -> None:
        self._processed_count = checkpoint.get("processed_count", 0)
        operator_states = checkpoint.get("operator_states", {})
        for operator in self._operators:
            transform = operator.get("transform")
            name = operator["name"]
            if name in operator_states and hasattr(transform, "_state"):
                transform._state = operator_states[name]

    def start(self) -> None:
        self._running = True

    def stop(self) -> None:
        self._running = False

    @property
    def processed_count(self) -> int:
        with self._lock:
            return self._processed_count

    @property
    def output_records(self) -> list[dict]:
        with self._lock:
            return list(self._output_records)

    @property
    def operator_names(self) -> list[str]:
        return [op["name"] for op in self._operators]

    def metrics(self) -> dict:
        return {
            "name": self.name,
            "parallelism": self._parallelism,
            "operators": self.operator_names,
            "processed_count": self.processed_count,
            "error_count": self._error_count,
            "checkpoints": len(self._checkpoints),
            "running": self._running,
        }

    def __repr__(self) -> str:
        return (
            f"StreamProcessor({self.name}, "
            f"operators={len(self._operators)}, "
            f"processed={self.processed_count})"
        )
