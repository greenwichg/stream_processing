"""Tests for the storage layer: data lake and schema registry."""

import unittest

from src.storage.data_lake import DataLake, IcebergTable
from src.storage.schema_registry import SchemaRegistry, Compatibility


class TestIcebergTable(unittest.TestCase):

    def setUp(self):
        self.table = IcebergTable(
            "orders",
            {"order_id": "string", "amount": "float"},
            partition_by=["date"],
        )

    def test_append(self):
        snapshot = self.table.append([
            {"order_id": "1", "amount": 100},
            {"order_id": "2", "amount": 200},
        ])
        self.assertEqual(snapshot["operation"], "append")
        self.assertEqual(snapshot["added_records"], 2)
        self.assertEqual(self.table.record_count, 2)

    def test_multiple_snapshots(self):
        self.table.append([{"order_id": "1"}])
        self.table.append([{"order_id": "2"}])
        self.assertEqual(self.table.snapshot_count, 2)
        self.assertEqual(self.table.record_count, 2)

    def test_overwrite(self):
        self.table.append([{"order_id": "1"}, {"order_id": "2"}])
        self.table.overwrite([{"order_id": "3"}])
        self.assertEqual(self.table.record_count, 1)

    def test_scan_all(self):
        self.table.append([{"order_id": "1"}, {"order_id": "2"}])
        results = self.table.scan()
        self.assertEqual(len(results), 2)

    def test_scan_with_predicate(self):
        self.table.append([
            {"order_id": "1", "amount": 100},
            {"order_id": "2", "amount": 500},
        ])
        results = self.table.scan(lambda r: r["amount"] > 200)
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0]["order_id"], "2")

    def test_time_travel(self):
        self.table.append([{"order_id": "1"}])
        self.table.append([{"order_id": "2"}])
        historical = self.table.time_travel(0)
        self.assertEqual(len(historical), 1)

    def test_current_snapshot(self):
        self.assertIsNone(self.table.current_snapshot)
        self.table.append([{"order_id": "1"}])
        self.assertIsNotNone(self.table.current_snapshot)


class TestDataLake(unittest.TestCase):

    def setUp(self):
        self.lake = DataLake("/data/test", "orc")

    def test_create_table(self):
        table = self.lake.create_table("orders", {"id": "string"})
        self.assertIsInstance(table, IcebergTable)

    def test_write_to_iceberg_table(self):
        self.lake.create_table("orders", {"id": "string"})
        result = self.lake.write("orders", [{"id": "1"}, {"id": "2"}])
        self.assertEqual(result["added_records"], 2)

    def test_write_raw_partitioned(self):
        result = self.lake.write("events", [{"id": "1"}], partition_key="2024-01")
        self.assertEqual(result["records_written"], 1)
        self.assertIn("2024-01", result["path"])

    def test_read_iceberg_table(self):
        self.lake.create_table("orders", {"id": "string"})
        self.lake.write("orders", [{"id": "1"}, {"id": "2"}])
        data = self.lake.read("orders")
        self.assertEqual(len(data), 2)

    def test_read_raw_partition(self):
        self.lake.write("events", [{"id": "1"}], partition_key="2024-01")
        data = self.lake.read("events", partition_key="2024-01")
        self.assertEqual(len(data), 1)

    def test_read_all_partitions(self):
        self.lake.write("events", [{"id": "1"}], partition_key="2024-01")
        self.lake.write("events", [{"id": "2"}], partition_key="2024-02")
        data = self.lake.read("events")
        self.assertEqual(len(data), 2)

    def test_list_tables(self):
        self.lake.create_table("orders", {"id": "string"})
        self.lake.write("events", [{"id": "1"}])
        tables = self.lake.list_tables()
        self.assertIn("orders", tables)
        self.assertIn("events", tables)

    def test_list_partitions(self):
        self.lake.write("events", [{"id": "1"}], partition_key="2024-01")
        self.lake.write("events", [{"id": "2"}], partition_key="2024-02")
        partitions = self.lake.list_partitions("events")
        self.assertEqual(len(partitions), 2)

    def test_table_stats_iceberg(self):
        self.lake.create_table("orders", {"id": "string"})
        self.lake.write("orders", [{"id": "1"}])
        stats = self.lake.table_stats("orders")
        self.assertEqual(stats["record_count"], 1)

    def test_write_and_read_counts(self):
        self.lake.write("t1", [{"id": "1"}])
        self.lake.read("t1")
        metrics = self.lake.metrics()
        self.assertEqual(metrics["write_count"], 1)
        self.assertEqual(metrics["read_count"], 1)


class TestSchemaRegistry(unittest.TestCase):

    def setUp(self):
        self.registry = SchemaRegistry()

    def test_register_schema(self):
        version = self.registry.register("orders", {"id": "string", "amount": "float"})
        self.assertEqual(version, 1)

    def test_get_latest_schema(self):
        self.registry.register("orders", {"id": "string"})
        self.registry.register("orders", {"id": "string", "status": "string"})
        schema = self.registry.get_schema("orders")
        self.assertIn("status", schema)

    def test_get_specific_version(self):
        self.registry.register("orders", {"id": "string"})
        self.registry.register("orders", {"id": "string", "extra": "string"})
        v1 = self.registry.get_schema("orders", version=1)
        self.assertNotIn("extra", v1)

    def test_backward_compatibility(self):
        self.registry.register("orders", {"id": "string"})
        # Adding a new field is backward compatible
        version = self.registry.register("orders", {"id": "string", "new_field": "string"})
        self.assertEqual(version, 2)

    def test_backward_incompatible_raises(self):
        self.registry.register("orders", {"id": "string", "amount": "float"})
        # Removing a field breaks backward compatibility
        with self.assertRaises(ValueError):
            self.registry.register("orders", {"id": "string"})

    def test_validate_record(self):
        self.registry.register("orders", {"id": "string", "amount": "float"})
        errors = self.registry.validate("orders", {"id": "abc", "amount": 99.5})
        self.assertEqual(len(errors), 0)

    def test_validate_missing_field(self):
        self.registry.register("orders", {"id": "string", "amount": "float"})
        errors = self.registry.validate("orders", {"id": "abc"})
        self.assertEqual(len(errors), 1)
        self.assertIn("amount", errors[0])

    def test_validate_wrong_type(self):
        self.registry.register("orders", {"id": "string", "amount": "float"})
        errors = self.registry.validate("orders", {"id": "abc", "amount": "not_a_number"})
        self.assertEqual(len(errors), 1)

    def test_list_subjects(self):
        self.registry.register("orders", {"id": "string"})
        self.registry.register("payments", {"id": "string"})
        subjects = self.registry.list_subjects()
        self.assertEqual(subjects, ["orders", "payments"])


if __name__ == "__main__":
    unittest.main()
