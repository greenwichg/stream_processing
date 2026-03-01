"""DynamoDB Streams connector for capturing item-level changes.

Consumes DynamoDB Streams shards to capture INSERT, MODIFY, and REMOVE
events, then emits structured change records for downstream processing
via Spark into the S3 data lake.
"""

import time
import uuid
from collections import defaultdict
from enum import Enum
from typing import Any


class StreamEventType(Enum):
    INSERT = "INSERT"
    MODIFY = "MODIFY"
    REMOVE = "REMOVE"


class ShardIterator:
    """Tracks position within a DynamoDB Streams shard."""

    def __init__(self, shard_id: str):
        self.shard_id = shard_id
        self.sequence_number = 0

    def advance(self) -> int:
        seq = self.sequence_number
        self.sequence_number += 1
        return seq


class DynamoDBStream:
    """Captures item-level changes from DynamoDB tables via streams.

    Models the DynamoDB Streams flow where each table change produces
    a stream record containing the item's key attributes, the new image
    (post-change state), and the old image (pre-change state).
    """

    def __init__(self, table_name: str, stream_arn: str | None = None):
        self._table_name = table_name
        self._stream_arn = stream_arn or f"arn:aws:dynamodb:us-east-1:123456789:table/{table_name}/stream"
        self._shards: dict[str, ShardIterator] = {}
        self._records: list[dict] = []
        self._event_count = 0
        self._enabled = False

    def enable(self, num_shards: int = 4) -> None:
        self._enabled = True
        for i in range(num_shards):
            shard_id = f"shard-{self._table_name}-{i:04d}"
            self._shards[shard_id] = ShardIterator(shard_id)

    def disable(self) -> None:
        self._enabled = False

    def put_item(self, item: dict, partition_key: str = "id") -> dict:
        if not self._enabled:
            raise RuntimeError(
                f"Stream not enabled for table '{self._table_name}'"
            )
        return self._emit_event(StreamEventType.INSERT, new_image=item,
                                partition_key=partition_key, item=item)

    def update_item(self, old_item: dict, new_item: dict,
                    partition_key: str = "id") -> dict:
        if not self._enabled:
            raise RuntimeError(
                f"Stream not enabled for table '{self._table_name}'"
            )
        return self._emit_event(StreamEventType.MODIFY, old_image=old_item,
                                new_image=new_item, partition_key=partition_key,
                                item=new_item)

    def delete_item(self, item: dict, partition_key: str = "id") -> dict:
        if not self._enabled:
            raise RuntimeError(
                f"Stream not enabled for table '{self._table_name}'"
            )
        return self._emit_event(StreamEventType.REMOVE, old_image=item,
                                partition_key=partition_key, item=item)

    def _emit_event(self, event_type: StreamEventType,
                    old_image: dict | None = None,
                    new_image: dict | None = None,
                    partition_key: str = "id",
                    item: dict | None = None) -> dict:
        key_value = (item or {}).get(partition_key, str(uuid.uuid4()))
        shard = self._assign_shard(str(key_value))
        seq = shard.advance()

        record = {
            "eventID": str(uuid.uuid4()),
            "eventName": event_type.value,
            "eventSource": "aws:dynamodb",
            "awsRegion": "us-east-1",
            "dynamodb": {
                "Keys": {partition_key: key_value},
                "NewImage": new_image,
                "OldImage": old_image,
                "SequenceNumber": f"{seq:012d}",
                "SizeBytes": len(str(new_image or old_image or {})),
                "StreamViewType": "NEW_AND_OLD_IMAGES",
            },
            "eventSourceARN": self._stream_arn,
            "timestamp": time.time(),
        }

        self._records.append(record)
        self._event_count += 1
        return record

    def _assign_shard(self, key: str) -> ShardIterator:
        shard_ids = list(self._shards.keys())
        idx = hash(key) % len(shard_ids)
        return self._shards[shard_ids[idx]]

    def get_records(self, shard_id: str | None = None,
                    limit: int | None = None) -> list[dict]:
        if shard_id:
            records = [
                r for r in self._records
                if self._record_shard(r) == shard_id
            ]
        else:
            records = list(self._records)

        if limit:
            records = records[:limit]
        return records

    def get_records_since(self, sequence_number: int) -> list[dict]:
        return [
            r for r in self._records
            if int(r["dynamodb"]["SequenceNumber"]) >= sequence_number
        ]

    def _record_shard(self, record: dict) -> str:
        keys = record["dynamodb"]["Keys"]
        key_value = str(list(keys.values())[0])
        shard_ids = list(self._shards.keys())
        idx = hash(key_value) % len(shard_ids)
        return shard_ids[idx]

    def extract_new_images(self, records: list[dict] | None = None) -> list[dict]:
        target = records if records is not None else self._records
        images = []
        for r in target:
            new_image = r["dynamodb"].get("NewImage")
            if new_image is not None:
                images.append(new_image)
        return images

    @property
    def table_name(self) -> str:
        return self._table_name

    @property
    def stream_arn(self) -> str:
        return self._stream_arn

    @property
    def event_count(self) -> int:
        return self._event_count

    @property
    def shard_count(self) -> int:
        return len(self._shards)

    @property
    def enabled(self) -> bool:
        return self._enabled

    def metrics(self) -> dict:
        return {
            "table_name": self._table_name,
            "stream_arn": self._stream_arn,
            "enabled": self._enabled,
            "shards": len(self._shards),
            "event_count": self._event_count,
            "record_count": len(self._records),
        }

    def __repr__(self) -> str:
        return (
            f"DynamoDBStream(table={self._table_name}, "
            f"shards={len(self._shards)}, "
            f"events={self._event_count})"
        )
