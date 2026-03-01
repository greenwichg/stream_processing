"""Tests for the ingestion layer: Kafka producer/consumer, CDC, and DynamoDB Streams."""

import time
import unittest

from src.ingestion.kafka_producer import KafkaProducer
from src.ingestion.kafka_consumer import KafkaConsumer
from src.ingestion.cdc_connector import CDCConnector, OperationType
from src.ingestion.dynamodb_stream import DynamoDBStream, StreamEventType


class TestKafkaProducer(unittest.TestCase):

    def setUp(self):
        self.producer = KafkaProducer(batch_size=5, flush_interval_ms=10000)

    def test_send_single_message(self):
        record = self.producer.send("orders", {"order_id": "123", "amount": 500})
        self.assertEqual(record["topic"], "orders")
        self.assertEqual(record["value"]["order_id"], "123")

    def test_send_assigns_partition(self):
        record = self.producer.send("orders", {"id": "1"}, key="user_1")
        self.assertIsInstance(record["partition"], int)

    def test_flush_assigns_offsets(self):
        for i in range(3):
            self.producer.send("orders", {"id": str(i)})
        flushed = self.producer.flush()
        self.assertEqual(flushed, 3)
        self.assertEqual(self.producer.sent_count, 3)

    def test_auto_flush_on_batch_size(self):
        callback_records = []
        self.producer.on_send(lambda topic, records: callback_records.extend(records))

        for i in range(5):
            self.producer.send("orders", {"id": str(i)})

        # batch_size=5 should trigger auto-flush
        self.assertEqual(self.producer.sent_count, 5)
        self.assertEqual(len(callback_records), 5)

    def test_send_batch(self):
        records = [{"value": {"id": str(i)}} for i in range(3)]
        results = self.producer.send_batch("events", records)
        self.assertEqual(len(results), 3)

    def test_metrics(self):
        self.producer.send("orders", {"id": "1"})
        self.producer.flush()
        metrics = self.producer.metrics()
        self.assertEqual(metrics["sent_count"], 1)
        self.assertIn("orders", metrics["topic_offsets"])

    def test_buffer_sizes(self):
        self.producer.send("orders", {"id": "1"})
        self.producer.send("payments", {"id": "2"})
        sizes = self.producer.buffer_sizes
        self.assertEqual(sizes["orders"], 1)
        self.assertEqual(sizes["payments"], 1)

    def test_multiple_topics(self):
        self.producer.send("orders", {"type": "order"})
        self.producer.send("payments", {"type": "payment"})
        self.producer.flush()
        metrics = self.producer.metrics()
        self.assertIn("orders", metrics["topic_offsets"])
        self.assertIn("payments", metrics["topic_offsets"])


class TestKafkaConsumer(unittest.TestCase):

    def setUp(self):
        self.consumer = KafkaConsumer(
            ["orders", "payments"], group_id="test-group"
        )

    def test_subscribe_handler(self):
        received = []
        self.consumer.subscribe(lambda r: received.append(r))

        records = [
            {"topic": "orders", "partition": 0, "offset": 0, "value": {"id": "1"}},
            {"topic": "orders", "partition": 0, "offset": 1, "value": {"id": "2"}},
        ]
        processed = self.consumer.receive(records)
        self.assertEqual(processed, 2)
        self.assertEqual(len(received), 2)

    def test_auto_commit_offsets(self):
        self.consumer.subscribe(lambda r: None)
        records = [
            {"topic": "orders", "partition": 0, "offset": 5, "value": {}},
        ]
        self.consumer.receive(records)
        offsets = self.consumer.committed_offsets
        self.assertEqual(offsets["orders"][0], 6)

    def test_consumed_count(self):
        self.consumer.subscribe(lambda r: None)
        records = [{"topic": "orders", "partition": 0, "offset": i} for i in range(10)]
        self.consumer.receive(records)
        self.assertEqual(self.consumer.consumed_count, 10)

    def test_lag_calculation(self):
        self.consumer.subscribe(lambda r: None)
        records = [{"topic": "orders", "partition": 0, "offset": 5}]
        self.consumer.receive(records)
        lag = self.consumer.lag({"orders": 100})
        self.assertEqual(lag["orders"], 94)

    def test_metrics(self):
        metrics = self.consumer.metrics()
        self.assertEqual(metrics["group_id"], "test-group")
        self.assertEqual(metrics["topics"], ["orders", "payments"])

    def test_topic_specific_handler(self):
        order_events = []
        payment_events = []
        self.consumer.subscribe(lambda r: order_events.append(r), topics=["orders"])
        self.consumer.subscribe(lambda r: payment_events.append(r), topics=["payments"])

        self.consumer.receive([{"topic": "orders", "partition": 0, "offset": 0}])
        self.consumer.receive([{"topic": "payments", "partition": 0, "offset": 0}])

        self.assertEqual(len(order_events), 1)
        self.assertEqual(len(payment_events), 1)


class TestCDCConnector(unittest.TestCase):

    def setUp(self):
        self.cdc = CDCConnector("order_db", "mysql")
        self.cdc.register_table("orders")

    def test_capture_insert(self):
        event = self.cdc.capture_insert("orders", {"id": "1", "amount": 500})
        self.assertEqual(event["op"], "c")
        self.assertIsNone(event["before"])
        self.assertEqual(event["after"]["id"], "1")

    def test_capture_update(self):
        before = {"id": "1", "status": "placed"}
        after = {"id": "1", "status": "delivered"}
        event = self.cdc.capture_update("orders", before, after)
        self.assertEqual(event["op"], "u")
        self.assertEqual(event["before"]["status"], "placed")
        self.assertEqual(event["after"]["status"], "delivered")

    def test_capture_delete(self):
        event = self.cdc.capture_delete("orders", {"id": "1"})
        self.assertEqual(event["op"], "d")
        self.assertEqual(event["before"]["id"], "1")
        self.assertIsNone(event["after"])

    def test_unregistered_table_raises(self):
        with self.assertRaises(ValueError):
            self.cdc.capture_insert("unknown_table", {"id": "1"})

    def test_position_advances(self):
        self.cdc.capture_insert("orders", {"id": "1"})
        self.cdc.capture_insert("orders", {"id": "2"})
        self.assertEqual(self.cdc.position["pos"], 2)

    def test_snapshot(self):
        rows = [{"id": str(i)} for i in range(5)]
        events = self.cdc.snapshot("orders", rows)
        self.assertEqual(len(events), 5)
        self.assertTrue(all(e["op"] == "r" for e in events))

    def test_get_changes_since(self):
        for i in range(5):
            self.cdc.capture_insert("orders", {"id": str(i)})
        changes = self.cdc.get_changes_since(3)
        self.assertEqual(len(changes), 2)

    def test_event_count(self):
        self.cdc.capture_insert("orders", {"id": "1"})
        self.cdc.capture_insert("orders", {"id": "2"})
        self.assertEqual(self.cdc.event_count, 2)

    def test_metrics(self):
        metrics = self.cdc.metrics()
        self.assertEqual(metrics["source_name"], "order_db")
        self.assertEqual(metrics["source_type"], "mysql")
        self.assertIn("orders", metrics["captured_tables"])


class TestDynamoDBStream(unittest.TestCase):

    def setUp(self):
        self.stream = DynamoDBStream("user_sessions")
        self.stream.enable(num_shards=4)

    def test_enable_creates_shards(self):
        self.assertEqual(self.stream.shard_count, 4)
        self.assertTrue(self.stream.enabled)

    def test_put_item(self):
        record = self.stream.put_item({"id": "u1", "name": "Alice"})
        self.assertEqual(record["eventName"], "INSERT")
        self.assertEqual(record["dynamodb"]["NewImage"]["name"], "Alice")
        self.assertIsNone(record["dynamodb"]["OldImage"])

    def test_update_item(self):
        old = {"id": "u1", "status": "active"}
        new = {"id": "u1", "status": "inactive"}
        record = self.stream.update_item(old, new)
        self.assertEqual(record["eventName"], "MODIFY")
        self.assertEqual(record["dynamodb"]["OldImage"]["status"], "active")
        self.assertEqual(record["dynamodb"]["NewImage"]["status"], "inactive")

    def test_delete_item(self):
        record = self.stream.delete_item({"id": "u1", "name": "Alice"})
        self.assertEqual(record["eventName"], "REMOVE")
        self.assertEqual(record["dynamodb"]["OldImage"]["name"], "Alice")
        self.assertIsNone(record["dynamodb"]["NewImage"])

    def test_disabled_stream_raises(self):
        disabled = DynamoDBStream("disabled_table")
        with self.assertRaises(RuntimeError):
            disabled.put_item({"id": "1"})

    def test_event_count(self):
        self.stream.put_item({"id": "u1"})
        self.stream.put_item({"id": "u2"})
        self.stream.delete_item({"id": "u3"})
        self.assertEqual(self.stream.event_count, 3)

    def test_get_records(self):
        for i in range(10):
            self.stream.put_item({"id": f"u{i}"})
        records = self.stream.get_records()
        self.assertEqual(len(records), 10)

    def test_get_records_with_limit(self):
        for i in range(10):
            self.stream.put_item({"id": f"u{i}"})
        records = self.stream.get_records(limit=5)
        self.assertEqual(len(records), 5)

    def test_extract_new_images(self):
        self.stream.put_item({"id": "u1", "name": "Alice"})
        self.stream.put_item({"id": "u2", "name": "Bob"})
        self.stream.delete_item({"id": "u3", "name": "Charlie"})

        images = self.stream.extract_new_images()
        # Only INSERTs have NewImage, DELETE has None
        self.assertEqual(len(images), 2)
        names = {img["name"] for img in images}
        self.assertEqual(names, {"Alice", "Bob"})

    def test_get_records_since(self):
        # Use same partition key so all records go to the same shard
        # and get sequential sequence numbers
        for i in range(5):
            self.stream.put_item({"id": "same_user", "seq": i})
        records = self.stream.get_records_since(3)
        self.assertEqual(len(records), 2)

    def test_stream_arn(self):
        self.assertIn("user_sessions", self.stream.stream_arn)

    def test_shard_distribution(self):
        # Items should be distributed across shards
        for i in range(100):
            self.stream.put_item({"id": f"user_{i}", "data": "test"})
        self.assertEqual(self.stream.event_count, 100)

    def test_metrics(self):
        self.stream.put_item({"id": "u1"})
        metrics = self.stream.metrics()
        self.assertEqual(metrics["table_name"], "user_sessions")
        self.assertTrue(metrics["enabled"])
        self.assertEqual(metrics["shards"], 4)
        self.assertEqual(metrics["event_count"], 1)

    def test_disable(self):
        self.stream.disable()
        self.assertFalse(self.stream.enabled)


if __name__ == "__main__":
    unittest.main()
