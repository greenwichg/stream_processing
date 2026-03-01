"""Tests for the processing layer: stream and batch processors."""

import unittest

from src.processing.stream_processor import StreamProcessor
from src.processing.batch_processor import BatchProcessor, BatchStatus
from src.processing.transforms import (
    MapTransform, FilterTransform, AggregateTransform,
    WindowTransform, JoinTransform,
)


class TestMapTransform(unittest.TestCase):

    def test_apply(self):
        t = MapTransform("double", lambda r: {**r, "x": r["x"] * 2})
        result = t.apply({"x": 5})
        self.assertEqual(result["x"], 10)

    def test_apply_batch(self):
        t = MapTransform("add_field", lambda r: {**r, "new": True})
        results = t.apply_batch([{"x": 1}, {"x": 2}])
        self.assertTrue(all(r["new"] for r in results))


class TestFilterTransform(unittest.TestCase):

    def test_apply(self):
        f = FilterTransform("positive", lambda r: r["x"] > 0)
        self.assertTrue(f.apply({"x": 5}))
        self.assertFalse(f.apply({"x": -1}))

    def test_apply_batch(self):
        f = FilterTransform("even", lambda r: r["x"] % 2 == 0)
        results = f.apply_batch([{"x": i} for i in range(6)])
        self.assertEqual(len(results), 3)


class TestAggregateTransform(unittest.TestCase):

    def test_aggregate(self):
        agg = AggregateTransform(
            "counter",
            key_fn=lambda r: r["city"],
            init_fn=lambda: 0,
            reduce_fn=lambda state, r: state + 1,
        )
        agg.add({"city": "Mumbai"})
        agg.add({"city": "Mumbai"})
        agg.add({"city": "Delhi"})

        state = agg.get_state()
        self.assertEqual(state["Mumbai"], 2)
        self.assertEqual(state["Delhi"], 1)

    def test_apply_batch(self):
        agg = AggregateTransform(
            "sum",
            key_fn=lambda r: r["type"],
            init_fn=lambda: 0,
            reduce_fn=lambda state, r: state + r["amount"],
        )
        records = [
            {"type": "A", "amount": 10},
            {"type": "A", "amount": 20},
            {"type": "B", "amount": 5},
        ]
        result = agg.apply_batch(records)
        self.assertEqual(result["A"], 30)
        self.assertEqual(result["B"], 5)

    def test_reset(self):
        agg = AggregateTransform("c", lambda r: "k", lambda: 0, lambda s, r: s + 1)
        agg.add({"x": 1})
        agg.reset()
        self.assertEqual(agg.get_state(), {})


class TestWindowTransform(unittest.TestCase):

    def test_add_record(self):
        import time
        w = WindowTransform("5s_window", window_size_ms=60000)
        result = w.add({"timestamp": time.time(), "value": 1})
        self.assertEqual(w.open_windows, 1)

    def test_close_all(self):
        import time
        now = time.time()
        w = WindowTransform("test", window_size_ms=60000)
        w.add({"timestamp": now})
        w.add({"timestamp": now + 0.001})
        windows = w.close_all()
        self.assertGreaterEqual(len(windows), 1)
        self.assertEqual(w.open_windows, 0)


class TestJoinTransform(unittest.TestCase):

    def test_join_matching_keys(self):
        join = JoinTransform("order_payment", "order_id", "order_id", window_ms=60000)
        join.add_left({"order_id": "1", "item": "Biryani", "timestamp": 1000.0})
        results = join.add_right({"order_id": "1", "method": "UPI", "timestamp": 1000.0})
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0]["item"], "Biryani")
        self.assertEqual(results[0]["method"], "UPI")

    def test_no_join_on_different_keys(self):
        join = JoinTransform("test", "id", "id", window_ms=60000)
        join.add_left({"id": "1", "timestamp": 1000.0})
        results = join.add_right({"id": "2", "timestamp": 1000.0})
        self.assertEqual(len(results), 0)


class TestStreamProcessor(unittest.TestCase):

    def setUp(self):
        self.sp = StreamProcessor("test_stream", parallelism=2)

    def test_map_operator(self):
        self.sp.map("enrich", lambda r: {**r, "enriched": True})
        results = self.sp.process([{"id": "1"}, {"id": "2"}])
        self.assertTrue(all(r["enriched"] for r in results))

    def test_filter_operator(self):
        self.sp.filter("high_value", lambda r: r.get("amount", 0) > 100)
        results = self.sp.process([
            {"amount": 50}, {"amount": 200}, {"amount": 150},
        ])
        self.assertEqual(len(results), 2)

    def test_chained_operators(self):
        self.sp.map("enrich", lambda r: {**r, "processed": True})
        self.sp.filter("filter", lambda r: r.get("amount", 0) > 100)
        results = self.sp.process([
            {"amount": 50}, {"amount": 200},
        ])
        self.assertEqual(len(results), 1)
        self.assertTrue(results[0]["processed"])

    def test_key_by(self):
        self.sp.key_by("city")
        results = self.sp.process([{"city": "Mumbai"}, {"city": "Delhi"}])
        self.assertEqual(results[0]["_key"], "Mumbai")
        self.assertEqual(results[1]["_key"], "Delhi")

    def test_processed_count(self):
        self.sp.map("identity", lambda r: r)
        self.sp.process([{"id": str(i)} for i in range(10)])
        self.assertEqual(self.sp.processed_count, 10)

    def test_checkpoint(self):
        self.sp.map("identity", lambda r: r)
        self.sp.process([{"id": "1"}])
        cp = self.sp.checkpoint()
        self.assertEqual(cp["processed_count"], 1)

    def test_sink(self):
        sink_data = []
        self.sp.map("identity", lambda r: r)
        self.sp.add_sink(lambda records: sink_data.extend(records))
        self.sp.process([{"id": "1"}, {"id": "2"}])
        self.assertEqual(len(sink_data), 2)

    def test_operator_names(self):
        self.sp.map("step1", lambda r: r)
        self.sp.filter("step2", lambda r: True)
        self.assertEqual(self.sp.operator_names, ["step1", "step2"])

    def test_metrics(self):
        self.sp.map("identity", lambda r: r)
        self.sp.process([{"id": "1"}])
        metrics = self.sp.metrics()
        self.assertEqual(metrics["name"], "test_stream")
        self.assertEqual(metrics["processed_count"], 1)


class TestBatchProcessor(unittest.TestCase):

    def setUp(self):
        self.bp = BatchProcessor("test_batch", partition_size=3)

    def test_create_and_run_job(self):
        job = self.bp.create_job("job1", "mysql", "s3")
        data = [{"id": str(i)} for i in range(5)]
        results = self.bp.run_job(job, data)
        self.assertEqual(len(results), 5)
        self.assertEqual(job.status, BatchStatus.COMPLETED)

    def test_transform_fn(self):
        job = self.bp.create_job(
            "job2", "mysql", "s3",
            transform_fn=lambda records: [
                {**r, "transformed": True} for r in records
            ],
        )
        results = self.bp.run_job(job, [{"id": "1"}])
        self.assertTrue(results[0]["transformed"])

    def test_partitioned_run(self):
        data = [{"id": str(i)} for i in range(10)]
        results = self.bp.run_partitioned("part_job", "mysql", "s3", data)
        self.assertEqual(len(results), 10)
        # partition_size=3, so 4 partitions for 10 records
        self.assertEqual(self.bp.job_count, 4)

    def test_job_summary(self):
        job = self.bp.create_job("j1", "mysql", "s3")
        self.bp.run_job(job, [{"id": "1"}])
        summary = self.bp.job_summary()
        self.assertEqual(summary["completed"], 1)

    def test_total_processed(self):
        job = self.bp.create_job("j1", "mysql", "s3")
        self.bp.run_job(job, [{"id": str(i)} for i in range(7)])
        self.assertEqual(self.bp.total_processed, 7)

    def test_failed_job(self):
        job = self.bp.create_job(
            "failing_job", "mysql", "s3",
            transform_fn=lambda r: (_ for _ in ()).throw(ValueError("fail")),
        )
        with self.assertRaises(Exception):
            self.bp.run_job(job, [{"id": "1"}])
        self.assertEqual(job.status, BatchStatus.FAILED)

    def test_extractor_and_loader(self):
        loaded = []
        self.bp.register_extractor("test_src", lambda: [{"x": 1}, {"x": 2}])
        self.bp.register_loader("test_sink", lambda records: loaded.extend(records))

        job = self.bp.create_job("j1", "test_src", "test_sink")
        self.bp.run_job(job)
        self.assertEqual(len(loaded), 2)


if __name__ == "__main__":
    unittest.main()
