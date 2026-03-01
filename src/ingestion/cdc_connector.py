"""Change Data Capture connector inspired by Debezium.

Captures row-level changes (INSERT, UPDATE, DELETE) from source
databases and emits them as structured change events to Kafka.
"""

import time
import uuid
from enum import Enum
from typing import Any


class OperationType(Enum):
    INSERT = "c"
    UPDATE = "u"
    DELETE = "d"
    SNAPSHOT = "r"


class CDCConnector:
    """Captures database changes and produces CDC events."""

    def __init__(self, source_name: str, source_type: str = "mysql",
                 server_id: int = 1):
        self._source_name = source_name
        self._source_type = source_type
        self._server_id = server_id
        self._position: dict[str, Any] = {"file": "", "pos": 0}
        self._captured_tables: set[str] = set()
        self._change_log: list[dict] = []
        self._running = False
        self._event_count = 0

    def register_table(self, table_name: str) -> None:
        self._captured_tables.add(table_name)

    def capture_change(self, table: str, operation: OperationType,
                       before: dict | None = None,
                       after: dict | None = None) -> dict:
        if table not in self._captured_tables:
            raise ValueError(
                f"Table '{table}' is not registered for CDC capture"
            )

        event = {
            "id": str(uuid.uuid4()),
            "source": {
                "connector": self._source_type,
                "name": self._source_name,
                "server_id": self._server_id,
                "table": table,
                "file": self._position["file"],
                "pos": self._position["pos"],
            },
            "op": operation.value,
            "ts_ms": int(time.time() * 1000),
            "before": before,
            "after": after,
        }

        self._position["pos"] += 1
        self._change_log.append(event)
        self._event_count += 1
        return event

    def capture_insert(self, table: str, row: dict) -> dict:
        return self.capture_change(table, OperationType.INSERT, after=row)

    def capture_update(self, table: str, before: dict, after: dict) -> dict:
        return self.capture_change(
            table, OperationType.UPDATE, before=before, after=after
        )

    def capture_delete(self, table: str, row: dict) -> dict:
        return self.capture_change(table, OperationType.DELETE, before=row)

    def snapshot(self, table: str, rows: list[dict]) -> list[dict]:
        events = []
        for row in rows:
            event = self.capture_change(
                table, OperationType.SNAPSHOT, after=row
            )
            events.append(event)
        return events

    def get_changes_since(self, position: int) -> list[dict]:
        return [e for e in self._change_log if e["source"]["pos"] >= position]

    def start(self) -> None:
        self._running = True

    def stop(self) -> None:
        self._running = False

    @property
    def position(self) -> dict:
        return dict(self._position)

    @property
    def event_count(self) -> int:
        return self._event_count

    @property
    def captured_tables(self) -> set[str]:
        return set(self._captured_tables)

    def metrics(self) -> dict:
        return {
            "source_name": self._source_name,
            "source_type": self._source_type,
            "position": self.position,
            "captured_tables": list(self._captured_tables),
            "event_count": self._event_count,
            "running": self._running,
        }

    def __repr__(self) -> str:
        return (
            f"CDCConnector(source={self._source_name}, "
            f"tables={len(self._captured_tables)}, "
            f"events={self._event_count})"
        )
