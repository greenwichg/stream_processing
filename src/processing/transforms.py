"""Data transformation primitives for stream and batch processing.

Provides composable transform operations (map, filter, aggregate,
window, join) that work across both stream and batch pipelines.
"""

import time
from collections import defaultdict
from typing import Any, Callable


class Transform:
    """A composable data transformation."""

    def __init__(self, name: str, fn: Callable[[dict], Any]):
        self.name = name
        self._fn = fn

    def apply(self, record: dict) -> Any:
        return self._fn(record)

    def __repr__(self) -> str:
        return f"Transform({self.name})"


class MapTransform(Transform):
    """Transforms each record individually."""

    def __init__(self, name: str, fn: Callable[[dict], dict]):
        super().__init__(name, fn)

    def apply_batch(self, records: list[dict]) -> list[dict]:
        return [self._fn(r) for r in records]


class FilterTransform(Transform):
    """Filters records based on a predicate."""

    def __init__(self, name: str, predicate: Callable[[dict], bool]):
        super().__init__(name, predicate)

    def apply(self, record: dict) -> bool:
        return self._fn(record)

    def apply_batch(self, records: list[dict]) -> list[dict]:
        return [r for r in records if self._fn(r)]


class AggregateTransform:
    """Aggregates records by key with a reduce function."""

    def __init__(self, name: str, key_fn: Callable[[dict], str],
                 init_fn: Callable[[], Any],
                 reduce_fn: Callable[[Any, dict], Any]):
        self.name = name
        self._key_fn = key_fn
        self._init_fn = init_fn
        self._reduce_fn = reduce_fn
        self._state: dict[str, Any] = {}

    def add(self, record: dict) -> dict[str, Any]:
        key = self._key_fn(record)
        if key not in self._state:
            self._state[key] = self._init_fn()
        self._state[key] = self._reduce_fn(self._state[key], record)
        return {key: self._state[key]}

    def apply_batch(self, records: list[dict]) -> dict[str, Any]:
        for record in records:
            self.add(record)
        return dict(self._state)

    def get_state(self) -> dict[str, Any]:
        return dict(self._state)

    def reset(self) -> None:
        self._state.clear()


class WindowTransform:
    """Collects records into time-based windows."""

    def __init__(self, name: str, window_size_ms: int,
                 slide_ms: int | None = None):
        self.name = name
        self._window_size_ms = window_size_ms
        self._slide_ms = slide_ms or window_size_ms
        self._windows: dict[int, list[dict]] = defaultdict(list)

    def add(self, record: dict) -> list[dict] | None:
        ts = record.get("timestamp", time.time())
        if isinstance(ts, float):
            ts = int(ts * 1000)

        window_start = (ts // self._slide_ms) * self._slide_ms
        self._windows[window_start].append(record)

        window_end = window_start + self._window_size_ms
        now_ms = int(time.time() * 1000)
        if now_ms >= window_end:
            return self.close_window(window_start)
        return None

    def close_window(self, window_start: int) -> list[dict]:
        records = self._windows.pop(window_start, [])
        return records

    def close_all(self) -> dict[int, list[dict]]:
        result = dict(self._windows)
        self._windows.clear()
        return result

    @property
    def open_windows(self) -> int:
        return len(self._windows)


class JoinTransform:
    """Joins two streams by key within a time window."""

    def __init__(self, name: str, left_key: str, right_key: str,
                 window_ms: int = 60000):
        self.name = name
        self._left_key = left_key
        self._right_key = right_key
        self._window_ms = window_ms
        self._left_buffer: dict[str, list[dict]] = defaultdict(list)
        self._right_buffer: dict[str, list[dict]] = defaultdict(list)

    def add_left(self, record: dict) -> list[dict]:
        key = str(record.get(self._left_key, ""))
        self._left_buffer[key].append(record)
        return self._try_join(key)

    def add_right(self, record: dict) -> list[dict]:
        key = str(record.get(self._right_key, ""))
        self._right_buffer[key].append(record)
        return self._try_join(key)

    def _try_join(self, key: str) -> list[dict]:
        left_records = self._left_buffer.get(key, [])
        right_records = self._right_buffer.get(key, [])
        results = []

        for left in left_records:
            for right in right_records:
                left_ts = left.get("timestamp", 0)
                right_ts = right.get("timestamp", 0)
                if isinstance(left_ts, float):
                    left_ts = int(left_ts * 1000)
                if isinstance(right_ts, float):
                    right_ts = int(right_ts * 1000)
                if abs(left_ts - right_ts) <= self._window_ms:
                    merged = {**left, **right, "_join_key": key}
                    results.append(merged)

        return results

    def flush(self) -> None:
        self._left_buffer.clear()
        self._right_buffer.clear()
