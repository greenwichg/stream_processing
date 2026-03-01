"""Tests for the query layer: query engine, real-time store, and Pinot store."""

import time
import unittest

from src.storage.data_lake import DataLake
from src.query.query_engine import QueryEngine
from src.query.realtime_store import RealtimeStore
from src.query.pinot_store import PinotStore


class TestQueryEngine(unittest.TestCase):

    def setUp(self):
        self.lake = DataLake()
        self.lake.create_table("orders", {"id": "string", "amount": "float", "city": "string"})
        self.lake.write("orders", [
            {"id": "1", "amount": 100, "city": "Mumbai"},
            {"id": "2", "amount": 500, "city": "Delhi"},
            {"id": "3", "amount": 200, "city": "Mumbai"},
            {"id": "4", "amount": 800, "city": "Bangalore"},
        ])
        self.engine = QueryEngine(self.lake)

    def test_basic_query(self):
        result = self.engine.query("orders")
        self.assertEqual(result.row_count, 4)

    def test_query_with_filter(self):
        result = self.engine.query(
            "orders", where=lambda r: r["amount"] > 300
        )
        self.assertEqual(result.row_count, 2)

    def test_query_with_columns(self):
        result = self.engine.query("orders", columns=["id", "amount"])
        for row in result.rows:
            self.assertIn("id", row)
            self.assertIn("amount", row)
            self.assertNotIn("city", row)

    def test_query_with_order_by(self):
        result = self.engine.query("orders", order_by="-amount")
        amounts = [r["amount"] for r in result.rows]
        self.assertEqual(amounts, sorted(amounts, reverse=True))

    def test_query_with_limit(self):
        result = self.engine.query("orders", limit=2)
        self.assertEqual(result.row_count, 2)

    def test_aggregate_count(self):
        result = self.engine.aggregate_query(
            "orders", group_by="city", agg_field="amount", agg_fn="count"
        )
        rows = {r["city"]: r["count_amount"] for r in result.rows}
        self.assertEqual(rows["Mumbai"], 2)
        self.assertEqual(rows["Delhi"], 1)

    def test_aggregate_sum(self):
        result = self.engine.aggregate_query(
            "orders", group_by="city", agg_field="amount", agg_fn="sum"
        )
        rows = {r["city"]: r["sum_amount"] for r in result.rows}
        self.assertEqual(rows["Mumbai"], 300)
        self.assertEqual(rows["Delhi"], 500)

    def test_cluster_tracking(self):
        self.engine.query("orders", cluster="adhoc")
        self.engine.query("orders", cluster="etl")
        self.engine.query("orders", cluster="reporting")
        stats = self.engine.cluster_stats()
        self.assertEqual(stats["adhoc"]["queries"], 1)
        self.assertEqual(stats["etl"]["queries"], 1)

    def test_query_count(self):
        self.engine.query("orders")
        self.engine.query("orders")
        self.assertEqual(self.engine.query_count, 2)

    def test_register_external_source(self):
        self.engine.register_source(
            "external_db",
            lambda table: [{"id": "ext_1", "name": "test"}],
        )
        result = self.engine.query("external_db")
        self.assertEqual(result.row_count, 1)


class TestRealtimeStore(unittest.TestCase):

    def setUp(self):
        self.store = RealtimeStore(segment_granularity_ms=3600000)
        self.base_ts = time.time()
        events = [
            {"item": "Biryani", "city": "Mumbai", "amount": 300, "timestamp": self.base_ts},
            {"item": "Biryani", "city": "Delhi", "amount": 250, "timestamp": self.base_ts},
            {"item": "Pizza", "city": "Mumbai", "amount": 400, "timestamp": self.base_ts},
            {"item": "Pizza", "city": "Bangalore", "amount": 350, "timestamp": self.base_ts},
            {"item": "Burger", "city": "Mumbai", "amount": 200, "timestamp": self.base_ts},
        ]
        self.store.ingest("orders", events)

    def test_ingest_count(self):
        self.assertEqual(self.store.ingested_count, 5)

    def test_segment_creation(self):
        self.assertGreaterEqual(self.store.segment_count, 1)

    def test_timeseries_count(self):
        result = self.store.query_timeseries("orders", "amount", aggregation="count")
        total = sum(r["value"] for r in result)
        self.assertEqual(total, 5)

    def test_timeseries_sum(self):
        result = self.store.query_timeseries("orders", "amount", aggregation="sum")
        total = sum(r["value"] for r in result)
        self.assertEqual(total, 1500)

    def test_topn(self):
        result = self.store.query_topn(
            "orders", dimension="item", metric="amount", n=2, aggregation="sum"
        )
        self.assertEqual(len(result), 2)
        # Pizza (400+350=750) should be first
        self.assertEqual(result[0]["item"], "Pizza")

    def test_group_by(self):
        result = self.store.query_group_by(
            "orders", dimensions=["city"], metric="amount", aggregation="count"
        )
        cities = {r["city"]: r["count_amount"] for r in result}
        self.assertEqual(cities["Mumbai"], 3)

    def test_group_by_with_filter(self):
        result = self.store.query_group_by(
            "orders", dimensions=["item"], metric="amount",
            aggregation="sum",
            where=lambda r: r.get("city") == "Mumbai",
        )
        items = {r["item"]: r["sum_amount"] for r in result}
        self.assertNotIn("Delhi", [r.get("city") for r in result])

    def test_query_count(self):
        self.store.query_timeseries("orders", "amount")
        self.store.query_topn("orders", "item", "amount")
        self.assertEqual(self.store.query_count, 2)

    def test_metrics(self):
        metrics = self.store.metrics()
        self.assertIn("orders", metrics["datasources"])
        self.assertEqual(metrics["ingested_count"], 5)


class TestPinotStore(unittest.TestCase):

    def setUp(self):
        self.store = PinotStore(segment_flush_size=100)
        self.store.create_table(
            "orders", table_type="REALTIME",
            time_column="timestamp",
            inverted_index_columns=["city", "item"],
        )
        self.store.ingest("orders", [
            {"id": "1", "item": "Biryani", "city": "Mumbai", "amount": 300, "timestamp": time.time()},
            {"id": "2", "item": "Biryani", "city": "Delhi", "amount": 250, "timestamp": time.time()},
            {"id": "3", "item": "Pizza", "city": "Mumbai", "amount": 400, "timestamp": time.time()},
            {"id": "4", "item": "Pizza", "city": "Bangalore", "amount": 350, "timestamp": time.time()},
            {"id": "5", "item": "Burger", "city": "Mumbai", "amount": 200, "timestamp": time.time()},
        ])

    def test_create_table(self):
        self.assertIn("orders", self.store.list_tables())

    def test_ingest_count(self):
        self.assertEqual(self.store.ingested_count, 5)

    def test_table_size(self):
        self.assertEqual(self.store.table_size("orders"), 5)

    def test_ingest_nonexistent_table_raises(self):
        with self.assertRaises(ValueError):
            self.store.ingest("nonexistent", [{"id": "1"}])

    def test_query_all(self):
        results = self.store.query_sql("orders")
        self.assertEqual(len(results), 5)

    def test_query_with_columns(self):
        results = self.store.query_sql("orders", columns=["id", "amount"])
        for row in results:
            self.assertIn("id", row)
            self.assertIn("amount", row)
            self.assertNotIn("city", row)

    def test_query_with_filter(self):
        results = self.store.query_sql(
            "orders", where=lambda r: r["amount"] > 300
        )
        self.assertEqual(len(results), 2)

    def test_query_with_order_by(self):
        results = self.store.query_sql("orders", order_by="-amount")
        amounts = [r["amount"] for r in results]
        self.assertEqual(amounts, sorted(amounts, reverse=True))

    def test_query_with_limit(self):
        results = self.store.query_sql("orders", limit=2)
        self.assertEqual(len(results), 2)

    def test_aggregate_count(self):
        results = self.store.query_sql(
            "orders", group_by="city", agg_fn="count", agg_column="amount"
        )
        cities = {r["city"]: r["count_amount"] for r in results}
        self.assertEqual(cities["Mumbai"], 3)
        self.assertEqual(cities["Delhi"], 1)

    def test_aggregate_sum(self):
        results = self.store.query_sql(
            "orders", group_by="city", agg_fn="sum", agg_column="amount"
        )
        cities = {r["city"]: r["sum_amount"] for r in results}
        self.assertEqual(cities["Mumbai"], 900)
        self.assertEqual(cities["Delhi"], 250)

    def test_aggregate_with_order_and_limit(self):
        results = self.store.query_sql(
            "orders", group_by="city", agg_fn="sum", agg_column="amount",
            order_by="-sum_amount", limit=2,
        )
        self.assertEqual(len(results), 2)
        self.assertEqual(results[0]["city"], "Mumbai")

    def test_inverted_index_lookup(self):
        results = self.store.lookup("orders", "item", "Biryani")
        self.assertEqual(len(results), 2)
        self.assertTrue(all(r["item"] == "Biryani" for r in results))

    def test_lookup_no_results(self):
        results = self.store.lookup("orders", "item", "Sushi")
        self.assertEqual(len(results), 0)

    def test_lookup_by_city(self):
        results = self.store.lookup("orders", "city", "Mumbai")
        self.assertEqual(len(results), 3)

    def test_query_count(self):
        self.store.query_sql("orders")
        self.store.lookup("orders", "item", "Biryani")
        self.assertEqual(self.store.query_count, 2)

    def test_segment_count(self):
        self.assertGreaterEqual(self.store.segment_count, 1)

    def test_metrics(self):
        metrics = self.store.metrics()
        self.assertIn("orders", metrics["tables"])
        self.assertEqual(metrics["ingested_count"], 5)

    def test_segment_rotation(self):
        # Create a store with tiny flush size to trigger rotation
        small_store = PinotStore(segment_flush_size=3)
        small_store.create_table("tiny")
        small_store.ingest("tiny", [{"id": str(i)} for i in range(10)])
        # Should have rotated at least once (3 per segment, 10 records)
        self.assertGreater(small_store.segment_count, 2)
        self.assertEqual(small_store.table_size("tiny"), 10)


if __name__ == "__main__":
    unittest.main()
