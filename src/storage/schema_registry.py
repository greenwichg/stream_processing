"""Schema registry for managing event and table schemas.

Provides schema versioning, compatibility checking, and
serialization/deserialization support.
"""

import time
from enum import Enum
from typing import Any


class Compatibility(Enum):
    BACKWARD = "backward"
    FORWARD = "forward"
    FULL = "full"
    NONE = "none"


class SchemaRegistry:
    """Manages versioned schemas for topics and tables."""

    def __init__(self):
        self._schemas: dict[str, list[dict]] = {}
        self._compatibility: dict[str, Compatibility] = {}

    def register(self, subject: str, schema: dict[str, str],
                 compatibility: Compatibility = Compatibility.BACKWARD) -> int:
        if subject not in self._schemas:
            self._schemas[subject] = []
            self._compatibility[subject] = compatibility

        existing = self._schemas[subject]
        if existing:
            latest = existing[-1]["schema"]
            if not self._check_compatibility(latest, schema, compatibility):
                raise ValueError(
                    f"Schema not compatible with {compatibility.value} mode"
                )

        version = len(existing) + 1
        self._schemas[subject].append({
            "version": version,
            "schema": schema,
            "registered_at": time.time(),
        })
        return version

    def get_schema(self, subject: str,
                   version: int | None = None) -> dict[str, str] | None:
        entries = self._schemas.get(subject, [])
        if not entries:
            return None
        if version is None:
            return entries[-1]["schema"]
        for entry in entries:
            if entry["version"] == version:
                return entry["schema"]
        return None

    def get_latest_version(self, subject: str) -> int:
        entries = self._schemas.get(subject, [])
        return len(entries)

    def list_subjects(self) -> list[str]:
        return sorted(self._schemas.keys())

    def validate(self, subject: str, record: dict) -> list[str]:
        schema = self.get_schema(subject)
        if schema is None:
            return [f"No schema registered for subject: {subject}"]

        errors = []
        for field, field_type in schema.items():
            if field not in record:
                errors.append(f"Missing required field: {field}")
            elif not self._check_type(record[field], field_type):
                errors.append(
                    f"Field '{field}' expected type '{field_type}', "
                    f"got '{type(record[field]).__name__}'"
                )
        return errors

    def _check_compatibility(self, old: dict, new: dict,
                             mode: Compatibility) -> bool:
        old_fields = set(old.keys())
        new_fields = set(new.keys())

        if mode == Compatibility.BACKWARD:
            return old_fields.issubset(new_fields)
        elif mode == Compatibility.FORWARD:
            return new_fields.issubset(old_fields)
        elif mode == Compatibility.FULL:
            return old_fields == new_fields
        return True

    def _check_type(self, value: Any, expected_type: str) -> bool:
        type_map = {
            "string": str,
            "int": int,
            "float": (int, float),
            "bool": bool,
            "dict": dict,
            "list": list,
        }
        expected = type_map.get(expected_type)
        if expected is None:
            return True
        return isinstance(value, expected)

    def metrics(self) -> dict:
        return {
            "subjects": self.list_subjects(),
            "total_versions": sum(
                len(v) for v in self._schemas.values()
            ),
        }
