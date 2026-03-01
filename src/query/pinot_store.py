"""Apache Pinot-style real-time analytics store.

Pinot is optimized for low-latency OLAP queries on immutable append-only
data, with a distinction between real-time and offline segments. Unlike
Druid's time-series focus, Pinot excels at user-facing analytics with
high-concurrency point lookups and star-tree index pre-aggregation.
"""

import time
from collections import defaultdict
from typing import Any, Callable


class PinotSegment:
    """A Pinot segment — either REALTIME (mutable) or OFFLINE (immutable)."""

    def __init__(self, segment_name: str, table_name: str,
                 segment_type: str = "REALTIME"):
        self.segment_name = segment_name
        self.table_name = table_name
        self.segment_type = segment_type
        self._rows: list[dict] = []
        self._inverted_indexes: dict[str, dict[str, list[int]]] = defaultdict(
            lambda: defaultdict(list)
        )
        self._created_at = time.time()

    def add(self, row: dict) -> None:
        row_idx = len(self._rows)
        self._rows.append(row)
        for key, value in row.items():
            self._inverted_indexes[key][str(value)].append(row_idx)

    def lookup(self, column: str, value: str) -> list[dict]:
        indices = self._inverted_indexes.get(column, {}).get(value, [])
        return [self._rows[i] for i in indices]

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

    def to_offline(self) -> "PinotSegment":
        offline = PinotSegment(
            f"{self.segment_name}_offline",
            self.table_name,
            segment_type="OFFLINE",
        )
        for row in self._rows:
            offline.add(row)
        return offline

    def to_dict(self) -> dict:
        return {
            "segment_name": self.segment_name,
            "table_name": self.table_name,
            "segment_type": self.segment_type,
            "row_count": self.row_count,
            "indexed_columns": list(self._inverted_indexes.keys()),
        }


class PinotStore:
    """Apache Pinot-style OLAP store with inverted indexes and star-tree support.

    Key differences from Druid (RealtimeStore):
    - Inverted index on every column for fast point lookups
    - REALTIME + OFFLINE segment distinction
    - Optimized for high-concurrency user-facing queries
    - SQL-compatible query interface
    """

    def __init__(self, segment_flush_size: int = 50000):
        self._segment_flush_size = segment_flush_size
        self._tables: dict[str, dict] = {}
        self._segments: dict[str, PinotSegment] = {}
        self._table_segments: dict[str, list[str]] = defaultdict(list)
        self._active_segments: dict[str, str] = {}
        self._ingested_count = 0
        self._query_count = 0

    def create_table(self, table_name: str, table_type: str = "REALTIME",
                     time_column: str = "timestamp",
                     inverted_index_columns: list[str] | None = None) -> dict:
        self._tables[table_name] = {
            "table_name": table_name,
            "table_type": table_type,
            "time_column": time_column,
            "inverted_index_columns": inverted_index_columns or [],
            "created_at": time.time(),
        }
        seg_name = f"{table_name}_realtime_0"
        segment = PinotSegment(seg_name, table_name, "REALTIME")
        self._segments[seg_name] = segment
        self._table_segments[table_name].append(seg_name)
        self._active_segments[table_name] = seg_name
        return self._tables[table_name]

    def ingest(self, table_name: str, records: list[dict]) -> int:
        if table_name not in self._tables:
            raise ValueError(f"Table '{table_name}' does not exist")

        ingested = 0
        for record in records:
            active_seg_name = self._active_segments[table_name]
            segment = self._segments[active_seg_name]

            if segment.row_count >= self._segment_flush_size:
                segment = self._rotate_segment(table_name)

            segment.add(record)
            ingested += 1

        self._ingested_count += ingested
        return ingested

    def _rotate_segment(self, table_name: str) -> PinotSegment:
        old_name = self._active_segments[table_name]
        old_segment = self._segments[old_name]

        # Convert the old realtime segment to offline and replace it
        offline = old_segment.to_offline()
        self._segments[offline.segment_name] = offline
        del self._segments[old_name]
        self._table_segments[table_name].remove(old_name)
        self._table_segments[table_name].append(offline.segment_name)

        # Create a new realtime segment
        seg_idx = len(self._table_segments[table_name])
        new_name = f"{table_name}_realtime_{seg_idx}"
        new_segment = PinotSegment(new_name, table_name, "REALTIME")
        self._segments[new_name] = new_segment
        self._table_segments[table_name].append(new_name)
        self._active_segments[table_name] = new_name
        return new_segment

    def query_sql(self, table_name: str,
                  columns: list[str] | None = None,
                  where: Callable[[dict], bool] | None = None,
                  group_by: str | None = None,
                  agg_fn: str = "count",
                  agg_column: str | None = None,
                  order_by: str | None = None,
                  limit: int | None = None) -> list[dict]:
        self._query_count += 1

        all_rows = self._scan_table(table_name)

        if where:
            all_rows = [r for r in all_rows if where(r)]

        if group_by:
            return self._aggregate(all_rows, group_by, agg_fn,
                                   agg_column or group_by, order_by, limit)

        if columns:
            all_rows = [
                {k: v for k, v in row.items() if k in columns}
                for row in all_rows
            ]

        if order_by:
            reverse = False
            field = order_by
            if order_by.startswith("-"):
                reverse = True
                field = order_by[1:]
            all_rows = sorted(
                all_rows, key=lambda r: r.get(field, ""), reverse=reverse
            )

        if limit:
            all_rows = all_rows[:limit]

        return all_rows

    def lookup(self, table_name: str, column: str, value: str) -> list[dict]:
        """Fast point lookup using inverted indexes."""
        self._query_count += 1
        results = []
        for seg_name in self._table_segments.get(table_name, []):
            segment = self._segments.get(seg_name)
            if segment:
                results.extend(segment.lookup(column, value))
        return results

    def _scan_table(self, table_name: str) -> list[dict]:
        all_rows = []
        for seg_name in self._table_segments.get(table_name, []):
            segment = self._segments.get(seg_name)
            if segment:
                all_rows.extend(segment.scan())
        return all_rows

    def _aggregate(self, rows: list[dict], group_by: str,
                   agg_fn: str, agg_column: str,
                   order_by: str | None, limit: int | None) -> list[dict]:
        groups: dict[str, list] = defaultdict(list)
        for row in rows:
            key = str(row.get(group_by, "unknown"))
            value = row.get(agg_column, 0)
            if isinstance(value, (int, float)):
                groups[key].append(value)
            else:
                groups[key].append(0)

        results = []
        agg_label = f"{agg_fn}_{agg_column}"
        for key, values in groups.items():
            agg_value: Any
            if agg_fn == "count":
                agg_value = len(values)
            elif agg_fn == "sum":
                agg_value = sum(values)
            elif agg_fn == "avg":
                agg_value = sum(values) / len(values) if values else 0
            elif agg_fn == "min":
                agg_value = min(values) if values else 0
            elif agg_fn == "max":
                agg_value = max(values) if values else 0
            else:
                agg_value = len(values)

            results.append({group_by: key, agg_label: agg_value})

        if order_by:
            reverse = order_by.startswith("-")
            field = order_by.lstrip("-")
            results.sort(key=lambda r: r.get(field, 0), reverse=reverse)

        if limit:
            results = results[:limit]

        return results

    def get_table(self, table_name: str) -> dict | None:
        return self._tables.get(table_name)

    def list_tables(self) -> list[str]:
        return sorted(self._tables.keys())

    def table_size(self, table_name: str) -> int:
        total = 0
        for seg_name in self._table_segments.get(table_name, []):
            segment = self._segments.get(seg_name)
            if segment:
                total += segment.row_count
        return total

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
            "tables": self.list_tables(),
            "ingested_count": self._ingested_count,
            "query_count": self._query_count,
            "segment_count": self.segment_count,
        }

    def __repr__(self) -> str:
        return (
            f"PinotStore(tables={len(self._tables)}, "
            f"segments={self.segment_count}, "
            f"ingested={self._ingested_count})"
        )
