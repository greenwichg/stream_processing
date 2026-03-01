"""Trino-style distributed query engine for the data lake.

Supports SQL-like queries across multiple data sources including
the S3 data lake, Iceberg tables, and external databases.
"""

import re
import time
from enum import Enum
from typing import Any, Callable

from src.storage.data_lake import DataLake


class ClusterType(Enum):
    ADHOC = "adhoc"
    ETL = "etl"
    REPORTING = "reporting"


class QueryResult:
    """Result of a query execution."""

    def __init__(self, rows: list[dict], columns: list[str],
                 query_id: str, cluster: str):
        self.rows = rows
        self.columns = columns
        self.query_id = query_id
        self.cluster = cluster
        self.row_count = len(rows)
        self.scanned_bytes = 0
        self.execution_time_ms = 0.0

    def to_dict(self) -> dict:
        return {
            "query_id": self.query_id,
            "cluster": self.cluster,
            "row_count": self.row_count,
            "columns": self.columns,
            "scanned_bytes": self.scanned_bytes,
            "execution_time_ms": self.execution_time_ms,
        }


class QueryEngine:
    """Distributed query engine supporting federated queries across sources."""

    def __init__(self, data_lake: DataLake | None = None):
        self._data_lake = data_lake
        self._sources: dict[str, Callable[[str], list[dict]]] = {}
        self._query_count = 0
        self._total_scanned_bytes = 0
        self._query_history: list[dict] = []
        self._clusters: dict[str, dict] = {
            "adhoc": {"workers": 10, "queries": 0},
            "etl": {"workers": 20, "queries": 0},
            "reporting": {"workers": 15, "queries": 0},
        }

    def register_source(self, name: str,
                        query_fn: Callable[[str], list[dict]]) -> None:
        self._sources[name] = query_fn

    def query(self, table: str, cluster: str = "adhoc",
              columns: list[str] | None = None,
              where: Callable[[dict], bool] | None = None,
              order_by: str | None = None,
              limit: int | None = None) -> QueryResult:
        start = time.time()
        query_id = f"q_{self._query_count}"
        self._query_count += 1

        if cluster in self._clusters:
            self._clusters[cluster]["queries"] += 1

        data = self._fetch_data(table)

        if where:
            data = [row for row in data if where(row)]

        if columns:
            data = [
                {k: v for k, v in row.items() if k in columns}
                for row in data
            ]
            result_columns = columns
        else:
            result_columns = list(data[0].keys()) if data else []

        if order_by and data:
            reverse = False
            field = order_by
            if order_by.startswith("-"):
                reverse = True
                field = order_by[1:]
            data = sorted(data, key=lambda r: r.get(field, ""), reverse=reverse)

        if limit:
            data = data[:limit]

        elapsed_ms = (time.time() - start) * 1000
        scanned = sum(len(str(row)) for row in data)

        result = QueryResult(data, result_columns, query_id, cluster)
        result.execution_time_ms = elapsed_ms
        result.scanned_bytes = scanned
        self._total_scanned_bytes += scanned

        self._query_history.append({
            "query_id": query_id,
            "table": table,
            "cluster": cluster,
            "row_count": result.row_count,
            "execution_time_ms": elapsed_ms,
            "timestamp": time.time(),
        })

        return result

    def aggregate_query(self, table: str, group_by: str,
                        agg_field: str, agg_fn: str = "count",
                        cluster: str = "adhoc",
                        where: Callable[[dict], bool] | None = None
                        ) -> QueryResult:
        start = time.time()
        query_id = f"q_{self._query_count}"
        self._query_count += 1

        if cluster in self._clusters:
            self._clusters[cluster]["queries"] += 1

        data = self._fetch_data(table)

        if where:
            data = [row for row in data if where(row)]

        groups: dict[str, list] = {}
        for row in data:
            key = str(row.get(group_by, "unknown"))
            if key not in groups:
                groups[key] = []
            groups[key].append(row.get(agg_field, 0))

        result_rows = []
        for key, values in groups.items():
            agg_value: Any
            if agg_fn == "count":
                agg_value = len(values)
            elif agg_fn == "sum":
                agg_value = sum(v for v in values if isinstance(v, (int, float)))
            elif agg_fn == "avg":
                nums = [v for v in values if isinstance(v, (int, float))]
                agg_value = sum(nums) / len(nums) if nums else 0
            elif agg_fn == "min":
                nums = [v for v in values if isinstance(v, (int, float))]
                agg_value = min(nums) if nums else 0
            elif agg_fn == "max":
                nums = [v for v in values if isinstance(v, (int, float))]
                agg_value = max(nums) if nums else 0
            else:
                agg_value = len(values)

            result_rows.append({
                group_by: key,
                f"{agg_fn}_{agg_field}": agg_value,
            })

        elapsed_ms = (time.time() - start) * 1000
        result = QueryResult(
            result_rows, [group_by, f"{agg_fn}_{agg_field}"],
            query_id, cluster
        )
        result.execution_time_ms = elapsed_ms

        self._query_history.append({
            "query_id": query_id,
            "table": table,
            "cluster": cluster,
            "type": "aggregate",
            "row_count": result.row_count,
            "execution_time_ms": elapsed_ms,
            "timestamp": time.time(),
        })

        return result

    def _fetch_data(self, table: str) -> list[dict]:
        if self._data_lake:
            data = self._data_lake.read(table)
            if data:
                return data

        source_fn = self._sources.get(table)
        if source_fn:
            return source_fn(table)

        return []

    @property
    def query_count(self) -> int:
        return self._query_count

    def cluster_stats(self) -> dict:
        return dict(self._clusters)

    def metrics(self) -> dict:
        return {
            "query_count": self._query_count,
            "total_scanned_bytes": self._total_scanned_bytes,
            "clusters": self.cluster_stats(),
            "sources": list(self._sources.keys()),
            "recent_queries": self._query_history[-10:],
        }

    def __repr__(self) -> str:
        return f"QueryEngine(queries={self._query_count})"
