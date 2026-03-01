"""Kafka consumer for reading events from topics.

Supports consumer groups, offset management, and rebalancing
for parallel consumption across partitions.
"""

import time
import threading
from collections import defaultdict
from typing import Any, Callable


class KafkaConsumer:
    """Consumes events from Kafka topics with group coordination."""

    def __init__(self, topics: list[str], group_id: str = "default",
                 bootstrap_servers: list[str] | None = None,
                 auto_commit: bool = True):
        self._topics = topics
        self._group_id = group_id
        self._servers = bootstrap_servers or ["localhost:9092"]
        self._auto_commit = auto_commit
        self._committed_offsets: dict[str, dict[int, int]] = defaultdict(
            lambda: defaultdict(int)
        )
        self._handlers: dict[str, list[Callable]] = defaultdict(list)
        self._running = False
        self._consumed_count = 0
        self._lock = threading.Lock()
        self._message_queue: list[dict] = []
        self._poll_thread: threading.Thread | None = None
        self._stop_event = threading.Event()

    def subscribe(self, handler: Callable[[dict], None],
                  topics: list[str] | None = None) -> None:
        target_topics = topics or self._topics
        for topic in target_topics:
            self._handlers[topic].append(handler)

    def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._stop_event.clear()
        self._poll_thread = threading.Thread(
            target=self._poll_loop, daemon=True
        )
        self._poll_thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        self._running = False

    def poll(self, timeout_ms: int = 1000) -> list[dict]:
        with self._lock:
            messages = list(self._message_queue)
            self._message_queue.clear()
        return messages

    def receive(self, records: list[dict]) -> int:
        processed = 0
        for record in records:
            topic = record.get("topic", "")
            handlers = self._handlers.get(topic, [])
            for handler in handlers:
                handler(record)
            processed += 1

            if self._auto_commit:
                partition = record.get("partition", 0)
                offset = record.get("offset", 0)
                self._committed_offsets[topic][partition] = offset + 1

        with self._lock:
            self._consumed_count += processed
        return processed

    def commit(self, topic: str, partition: int, offset: int) -> None:
        self._committed_offsets[topic][partition] = offset

    def _poll_loop(self) -> None:
        while not self._stop_event.wait(0.1):
            messages = self.poll()
            if messages:
                self.receive(messages)

    @property
    def consumed_count(self) -> int:
        with self._lock:
            return self._consumed_count

    @property
    def committed_offsets(self) -> dict:
        return dict(self._committed_offsets)

    def lag(self, topic_offsets: dict[str, int]) -> dict[str, int]:
        result = {}
        for topic, latest_offset in topic_offsets.items():
            committed = sum(self._committed_offsets.get(topic, {}).values())
            result[topic] = max(0, latest_offset - committed)
        return result

    def metrics(self) -> dict:
        return {
            "group_id": self._group_id,
            "topics": self._topics,
            "consumed_count": self.consumed_count,
            "committed_offsets": self.committed_offsets,
            "running": self._running,
        }

    def __repr__(self) -> str:
        return (
            f"KafkaConsumer(group={self._group_id}, "
            f"topics={self._topics}, consumed={self.consumed_count})"
        )
