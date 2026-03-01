"""Dashboard data provider for visualization tools.

Provides structured data for Superset, Redash, and Jupyter
dashboards with real-time and historical views.
"""

import time
from typing import Any

from src.monitoring.metrics import MetricsCollector


class DashboardProvider:
    """Provides dashboard-ready data from pipeline metrics."""

    def __init__(self, metrics: MetricsCollector):
        self._metrics = metrics
        self._panels: dict[str, dict] = {}
        self._refresh_count = 0

    def register_panel(self, panel_id: str, title: str,
                       metric_names: list[str],
                       chart_type: str = "timeseries") -> None:
        self._panels[panel_id] = {
            "panel_id": panel_id,
            "title": title,
            "metric_names": metric_names,
            "chart_type": chart_type,
        }

    def get_panel_data(self, panel_id: str) -> dict | None:
        panel = self._panels.get(panel_id)
        if panel is None:
            return None

        data = {}
        for metric_name in panel["metric_names"]:
            counter = self._metrics.get_counter(metric_name)
            gauge = self._metrics.get_gauge(metric_name)
            histogram = self._metrics.get_histogram_stats(metric_name)
            timeseries = self._metrics.get_timeseries(metric_name, last_n=100)

            data[metric_name] = {
                "counter": counter,
                "gauge": gauge,
                "histogram": histogram,
                "timeseries": timeseries,
            }

        return {
            **panel,
            "data": data,
            "refreshed_at": time.time(),
        }

    def get_overview(self) -> dict:
        self._refresh_count += 1
        snapshot = self._metrics.snapshot()
        alerts = self._metrics.get_alerts(limit=10)

        return {
            "snapshot": snapshot,
            "alerts": alerts,
            "panels": list(self._panels.keys()),
            "refresh_count": self._refresh_count,
            "timestamp": time.time(),
        }

    def get_pipeline_health(self) -> dict:
        snapshot = self._metrics.snapshot()
        counters = snapshot.get("counters", {})
        gauges = snapshot.get("gauges", {})

        ingested = counters.get("events_ingested", 0)
        processed = counters.get("events_processed", 0)
        errors = counters.get("errors", 0)

        error_rate = errors / max(processed, 1)
        throughput = gauges.get("throughput_per_second", 0)

        return {
            "status": "healthy" if error_rate < 0.01 else "degraded",
            "events_ingested": ingested,
            "events_processed": processed,
            "error_count": errors,
            "error_rate": round(error_rate, 6),
            "throughput_per_second": throughput,
            "active_alerts": len(self._metrics.get_alerts()),
            "timestamp": time.time(),
        }

    def list_panels(self) -> list[dict]:
        return [
            {
                "panel_id": p["panel_id"],
                "title": p["title"],
                "chart_type": p["chart_type"],
            }
            for p in self._panels.values()
        ]

    def metrics(self) -> dict:
        return {
            "panels": len(self._panels),
            "refresh_count": self._refresh_count,
        }

    def __repr__(self) -> str:
        return f"DashboardProvider(panels={len(self._panels)})"
