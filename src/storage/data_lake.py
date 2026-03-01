"""Data lake storage layer with Iceberg table support.

Manages partitioned data storage in S3 with ORC format,
Iceberg table metadata, and time-travel capabilities.
"""

import time
import uuid
from collections import defaultdict
from typing import Any


class IcebergTable:
    """An Iceberg-managed table with snapshot isolation."""

    def __init__(self, name: str, schema: dict[str, str],
                 partition_by: list[str] | None = None):
        self.name = name
        self.schema = schema
        self._partition_by = partition_by or []
        self._snapshots: list[dict] = []
        self._data: list[dict] = []
        self._manifest_files: list[str] = []

    def append(self, records: list[dict]) -> dict:
        snapshot_id = str(uuid.uuid4())
        snapshot = {
            "snapshot_id": snapshot_id,
            "timestamp": time.time(),
            "operation": "append",
            "added_records": len(records),
            "total_records": len(self._data) + len(records),
        }

        self._data.extend(records)
        self._snapshots.append(snapshot)
        manifest = f"s3://warehouse/{self.name}/metadata/snap-{snapshot_id}.avro"
        self._manifest_files.append(manifest)
        return snapshot

    def overwrite(self, records: list[dict]) -> dict:
        snapshot_id = str(uuid.uuid4())
        snapshot = {
            "snapshot_id": snapshot_id,
            "timestamp": time.time(),
            "operation": "overwrite",
            "removed_records": len(self._data),
            "added_records": len(records),
            "total_records": len(records),
        }

        self._data = list(records)
        self._snapshots.append(snapshot)
        return snapshot

    def scan(self, predicate: Any | None = None) -> list[dict]:
        if predicate is None:
            return list(self._data)
        return [r for r in self._data if predicate(r)]

    def time_travel(self, snapshot_index: int) -> list[dict]:
        if snapshot_index < 0 or snapshot_index >= len(self._snapshots):
            raise IndexError(f"Snapshot {snapshot_index} does not exist")
        total = self._snapshots[snapshot_index]["total_records"]
        return self._data[:total]

    @property
    def current_snapshot(self) -> dict | None:
        return self._snapshots[-1] if self._snapshots else None

    @property
    def record_count(self) -> int:
        return len(self._data)

    @property
    def snapshot_count(self) -> int:
        return len(self._snapshots)

    def to_dict(self) -> dict:
        return {
            "name": self.name,
            "schema": self.schema,
            "partition_by": self._partition_by,
            "record_count": self.record_count,
            "snapshot_count": self.snapshot_count,
        }


class DataLake:
    """S3-based data lake with partitioned ORC storage and Iceberg tables."""

    def __init__(self, base_path: str = "/data/lake",
                 default_format: str = "orc"):
        self._base_path = base_path
        self._default_format = default_format
        self._tables: dict[str, IcebergTable] = {}
        self._raw_partitions: dict[str, dict[str, list[dict]]] = defaultdict(dict)
        self._write_count = 0
        self._read_count = 0

    def create_table(self, name: str, schema: dict[str, str],
                     partition_by: list[str] | None = None) -> IcebergTable:
        table = IcebergTable(name, schema, partition_by)
        self._tables[name] = table
        return table

    def get_table(self, name: str) -> IcebergTable | None:
        return self._tables.get(name)

    def write(self, table_name: str, records: list[dict],
              partition_key: str | None = None) -> dict:
        table = self._tables.get(table_name)
        if table:
            snapshot = table.append(records)
            self._write_count += len(records)
            return snapshot

        partition = partition_key or "default"
        if partition not in self._raw_partitions[table_name]:
            self._raw_partitions[table_name][partition] = []
        self._raw_partitions[table_name][partition].extend(records)
        self._write_count += len(records)

        return {
            "table": table_name,
            "partition": partition,
            "records_written": len(records),
            "path": f"{self._base_path}/{table_name}/{partition}/",
        }

    def read(self, table_name: str, partition_key: str | None = None,
             predicate: Any | None = None) -> list[dict]:
        self._read_count += 1

        table = self._tables.get(table_name)
        if table:
            return table.scan(predicate)

        if partition_key:
            return list(
                self._raw_partitions.get(table_name, {}).get(partition_key, [])
            )

        all_records = []
        for partition_data in self._raw_partitions.get(table_name, {}).values():
            all_records.extend(partition_data)
        return all_records

    def list_tables(self) -> list[str]:
        all_tables = set(self._tables.keys())
        all_tables.update(self._raw_partitions.keys())
        return sorted(all_tables)

    def list_partitions(self, table_name: str) -> list[str]:
        return sorted(self._raw_partitions.get(table_name, {}).keys())

    def table_stats(self, table_name: str) -> dict:
        table = self._tables.get(table_name)
        if table:
            return table.to_dict()

        partitions = self._raw_partitions.get(table_name, {})
        total = sum(len(records) for records in partitions.values())
        return {
            "name": table_name,
            "partitions": len(partitions),
            "total_records": total,
            "format": self._default_format,
        }

    def metrics(self) -> dict:
        return {
            "base_path": self._base_path,
            "format": self._default_format,
            "tables": self.list_tables(),
            "iceberg_tables": list(self._tables.keys()),
            "write_count": self._write_count,
            "read_count": self._read_count,
        }

    def __repr__(self) -> str:
        return (
            f"DataLake(path={self._base_path}, "
            f"tables={len(self.list_tables())})"
        )
