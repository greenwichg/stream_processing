"""Druid-style real-time analytics store.

Provides sub-second query responses for high-cardinality,
time-series event data with columnar storage and pre-aggregation.
"""

import time
from collections import defaultdict
from typing import Any, Callable


class Segment:
    """A time-partitioned data segment."""

    def __init__(self, segment_id: str, interval_start: int, interval_end: int):
        self.segment_id = segment_id
        self.interval_start = interval_start
        self.interval_end = interval_end
        self._rows: list[dict] = []
        self._columns: dict[str, list] = defaultdict(list)

    def add(self, row: dict) -> None:
        self._rows.append(row)
        for key, value in row.items():
            self._columns[key].append(value)

    @property
    def row_count(self) -> int:
        return len(self._rows)

    def scan(self, columns: list[str] | None = None) -> list[dict]:
        if columns is None:
            return list(self._rows)
        return [
            {k: v for k, v in row.items() if k in columns}
            for row in self._rows
        ]

    def to_dict(self) -> dict:
        return {
            "segment_id": self.segment_id,
            "interval_start": self.interval_start,
            "interval_end": self.interval_end,
            "row_count": self.row_count,
        }


class RealtimeStore:
    """Real-time analytics store with columnar segments and fast aggregation."""

    def __init__(self, segment_granularity_ms: int = 3600000):
        self._segment_granularity_ms = segment_granularity_ms
        self._segments: dict[str, Segment] = {}
        self._datasources: dict[str, list[str]] = defaultdict(list)
        self._ingested_count = 0
        self._query_count = 0

    def ingest(self, datasource: str, events: list[dict]) -> int:
        ingested = 0
        for event in events:
            ts = event.get("timestamp", time.time())
            if isinstance(ts, float):
                ts_ms = int(ts * 1000)
            else:
                ts_ms = ts

            segment_start = (ts_ms // self._segment_granularity_ms) * self._segment_granularity_ms
            segment_end = segment_start + self._segment_granularity_ms
            segment_id = f"{datasource}_{segment_start}"

            if segment_id not in self._segments:
                self._segments[segment_id] = Segment(
                    segment_id, segment_start, segment_end
                )
                self._datasources[datasource].append(segment_id)

            self._segments[segment_id].add(event)
            ingested += 1

        self._ingested_count += ingested
        return ingested

    def query_timeseries(self, datasource: str, metric: str,
                         aggregation: str = "count",
                         time_start: float | None = None,
                         time_end: float | None = None) -> list[dict]:
        self._query_count += 1
        segments = self._get_segments(datasource, time_start, time_end)

        results = []
        for segment in segments:
            rows = segment.scan()
            values = [r.get(metric, 0) for r in rows
                      if isinstance(r.get(metric, 0), (int, float))]

            agg_value: Any
            if aggregation == "count":
                agg_value = len(rows)
            elif aggregation == "sum":
                agg_value = sum(values)
            elif aggregation == "avg":
                agg_value = sum(values) / len(values) if values else 0
            elif aggregation == "min":
                agg_value = min(values) if values else 0
            elif aggregation == "max":
                agg_value = max(values) if values else 0
            else:
                agg_value = len(rows)

            results.append({
                "timestamp": segment.interval_start,
                "value": agg_value,
            })

        return sorted(results, key=lambda r: r["timestamp"])

    def query_topn(self, datasource: str, dimension: str,
                   metric: str, n: int = 10,
                   aggregation: str = "sum") -> list[dict]:
        self._query_count += 1
        segment_ids = self._datasources.get(datasource, [])

        dim_values: dict[str, list] = defaultdict(list)
        for seg_id in segment_ids:
            segment = self._segments.get(seg_id)
            if segment is None:
                continue
            for row in segment.scan():
                dim_key = str(row.get(dimension, "unknown"))
                value = row.get(metric, 0)
                if isinstance(value, (int, float)):
                    dim_values[dim_key].append(value)

        results = []
        for dim_key, values in dim_values.items():
            if aggregation == "sum":
                agg = sum(values)
            elif aggregation == "count":
                agg = len(values)
            elif aggregation == "avg":
                agg = sum(values) / len(values) if values else 0
            else:
                agg = sum(values)

            results.append({
                dimension: dim_key,
                f"{aggregation}_{metric}": agg,
            })

        results.sort(key=lambda r: r.get(f"{aggregation}_{metric}", 0),
                     reverse=True)
        return results[:n]

    def query_group_by(self, datasource: str, dimensions: list[str],
                       metric: str, aggregation: str = "count",
                       where: Callable[[dict], bool] | None = None
                       ) -> list[dict]:
        self._query_count += 1
        segment_ids = self._datasources.get(datasource, [])

        groups: dict[tuple, list] = defaultdict(list)
        for seg_id in segment_ids:
            segment = self._segments.get(seg_id)
            if segment is None:
                continue
            for row in segment.scan():
                if where and not where(row):
                    continue
                group_key = tuple(str(row.get(d, "")) for d in dimensions)
                value = row.get(metric, 0)
                if isinstance(value, (int, float)):
                    groups[group_key].append(value)

        results = []
        for group_key, values in groups.items():
            row = dict(zip(dimensions, group_key))
            if aggregation == "count":
                row[f"{aggregation}_{metric}"] = len(values)
            elif aggregation == "sum":
                row[f"{aggregation}_{metric}"] = sum(values)
            elif aggregation == "avg":
                row[f"{aggregation}_{metric}"] = (
                    sum(values) / len(values) if values else 0
                )
            else:
                row[f"{aggregation}_{metric}"] = len(values)
            results.append(row)

        return results

    def _get_segments(self, datasource: str,
                      time_start: float | None = None,
                      time_end: float | None = None) -> list[Segment]:
        segment_ids = self._datasources.get(datasource, [])
        segments = []

        for seg_id in segment_ids:
            segment = self._segments.get(seg_id)
            if segment is None:
                continue

            if time_start and segment.interval_end <= time_start * 1000:
                continue
            if time_end and segment.interval_start >= time_end * 1000:
                continue

            segments.append(segment)

        return segments

    @property
    def ingested_count(self) -> int:
        return self._ingested_count

    @property
    def query_count(self) -> int:
        return self._query_count

    @property
    def segment_count(self) -> int:
        return len(self._segments)

    def metrics(self) -> dict:
        return {
            "ingested_count": self._ingested_count,
            "query_count": self._query_count,
            "segment_count": self.segment_count,
            "datasources": list(self._datasources.keys()),
        }

    def __repr__(self) -> str:
        return (
            f"RealtimeStore(segments={self.segment_count}, "
            f"ingested={self._ingested_count})"
        )
