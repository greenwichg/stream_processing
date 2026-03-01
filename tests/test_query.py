"""Tests for the query layer: query engine and real-time store."""

import time
import unittest

from src.storage.data_lake import DataLake
from src.query.query_engine import QueryEngine
from src.query.realtime_store import RealtimeStore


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


if __name__ == "__main__":
    unittest.main()
