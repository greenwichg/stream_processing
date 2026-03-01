"""Pipeline metrics collection and aggregation.

Collects throughput, latency, error rates, and resource
utilization metrics across all pipeline components.
"""

import time
from collections import defaultdict
from typing import Any


class MetricsCollector:
    """Collects and aggregates pipeline metrics."""

    def __init__(self):
        self._counters: dict[str, int] = defaultdict(int)
        self._gauges: dict[str, float] = {}
        self._histograms: dict[str, list[float]] = defaultdict(list)
        self._timeseries: dict[str, list[dict]] = defaultdict(list)
        self._alerts: list[dict] = []
        self._thresholds: dict[str, float] = {}

    def increment(self, name: str, value: int = 1) -> None:
        self._counters[name] += value

    def set_gauge(self, name: str, value: float) -> None:
        self._gauges[name] = value
        self._timeseries[name].append({
            "timestamp": time.time(),
            "value": value,
        })
        self._check_threshold(name, value)

    def record_histogram(self, name: str, value: float) -> None:
        self._histograms[name].append(value)

    def set_threshold(self, metric: str, max_value: float) -> None:
        self._thresholds[metric] = max_value

    def _check_threshold(self, name: str, value: float) -> None:
        threshold = self._thresholds.get(name)
        if threshold is not None and value > threshold:
            self._alerts.append({
                "metric": name,
                "value": value,
                "threshold": threshold,
                "timestamp": time.time(),
                "message": f"{name} ({value}) exceeded threshold ({threshold})",
            })

    def get_counter(self, name: str) -> int:
        return self._counters.get(name, 0)

    def get_gauge(self, name: str) -> float | None:
        return self._gauges.get(name)

    def get_histogram_stats(self, name: str) -> dict[str, float] | None:
        values = self._histograms.get(name)
        if not values:
            return None

        sorted_vals = sorted(values)
        count = len(sorted_vals)
        return {
            "count": count,
            "min": sorted_vals[0],
            "max": sorted_vals[-1],
            "mean": sum(sorted_vals) / count,
            "p50": sorted_vals[count // 2],
            "p95": sorted_vals[int(count * 0.95)] if count > 1 else sorted_vals[0],
            "p99": sorted_vals[int(count * 0.99)] if count > 1 else sorted_vals[0],
        }

    def get_timeseries(self, name: str, last_n: int | None = None) -> list[dict]:
        series = self._timeseries.get(name, [])
        if last_n:
            return series[-last_n:]
        return list(series)

    def get_alerts(self, limit: int = 50) -> list[dict]:
        return self._alerts[-limit:]

    def clear_alerts(self) -> int:
        count = len(self._alerts)
        self._alerts.clear()
        return count

    def snapshot(self) -> dict:
        return {
            "counters": dict(self._counters),
            "gauges": dict(self._gauges),
            "histograms": {
                name: self.get_histogram_stats(name)
                for name in self._histograms
            },
            "active_alerts": len(self._alerts),
        }

    def reset(self) -> None:
        self._counters.clear()
        self._gauges.clear()
        self._histograms.clear()
        self._timeseries.clear()
        self._alerts.clear()

    def __repr__(self) -> str:
        return (
            f"MetricsCollector(counters={len(self._counters)}, "
            f"gauges={len(self._gauges)}, "
            f"alerts={len(self._alerts)})"
        )
