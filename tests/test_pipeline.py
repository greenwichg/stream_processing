"""Tests for the pipeline orchestrator, DAGs, and scheduler."""

import unittest

from src.orchestration.dag import DAG, Task, TaskStatus
from src.orchestration.scheduler import Scheduler, ScheduleState
from src.pipeline import Pipeline, PipelineBuilder
from src.monitoring.metrics import MetricsCollector
from src.monitoring.dashboard import DashboardProvider


class TestTask(unittest.TestCase):

    def test_execute(self):
        task = Task("t1", callable_fn=lambda: 42)
        result = task.execute()
        self.assertEqual(result, 42)
        self.assertEqual(task.status, TaskStatus.SUCCESS)

    def test_execute_with_kwargs(self):
        task = Task("t1", callable_fn=lambda x=0: x * 2)
        result = task.execute(x=5)
        self.assertEqual(result, 10)

    def test_failed_task(self):
        def fail():
            raise ValueError("boom")
        task = Task("t1", callable_fn=fail)
        with self.assertRaises(ValueError):
            task.execute()
        self.assertEqual(task.status, TaskStatus.FAILED)
        self.assertEqual(task.error, "boom")

    def test_retry(self):
        call_count = 0
        def flaky():
            nonlocal call_count
            call_count += 1
            if call_count < 2:
                raise ValueError("transient")
            return "ok"

        task = Task("t1", callable_fn=flaky, retries=1)
        result = task.execute()
        self.assertEqual(result, "ok")
        self.assertEqual(task.attempts, 2)

    def test_set_upstream_downstream(self):
        t1 = Task("t1")
        t2 = Task("t2")
        t1.set_downstream(t2)
        self.assertIn("t2", t1.downstream)
        self.assertIn("t1", t2.upstream)

    def test_rshift_operator(self):
        t1 = Task("t1")
        t2 = Task("t2")
        t3 = Task("t3")
        t1 >> t2 >> t3
        self.assertIn("t2", t1.downstream)
        self.assertIn("t3", t2.downstream)

    def test_reset(self):
        task = Task("t1", callable_fn=lambda: 1)
        task.execute()
        task.reset()
        self.assertEqual(task.status, TaskStatus.PENDING)
        self.assertIsNone(task.result)

    def test_duration(self):
        task = Task("t1", callable_fn=lambda: None)
        task.execute()
        self.assertIsNotNone(task.duration_seconds)


class TestDAG(unittest.TestCase):

    def test_simple_dag(self):
        dag = DAG("test_dag")
        t1 = Task("extract", callable_fn=lambda: [1, 2, 3])
        t2 = Task("transform", callable_fn=lambda: "done")
        t1 >> t2
        dag.add_task(t1)
        dag.add_task(t2)

        result = dag.run()
        self.assertEqual(result["status"], "success")

    def test_execution_order(self):
        dag = DAG("ordered")
        t1 = Task("a")
        t2 = Task("b")
        t3 = Task("c")
        t1 >> t2 >> t3
        dag.add_task(t1)
        dag.add_task(t2)
        dag.add_task(t3)

        order = dag.execution_order()
        self.assertEqual(order.index("a"), 0)
        self.assertLess(order.index("b"), order.index("c"))

    def test_failed_upstream_skips_downstream(self):
        dag = DAG("skip_test")
        t1 = Task("fail_task", callable_fn=lambda: (_ for _ in ()).throw(ValueError("fail")))
        t2 = Task("skip_task", callable_fn=lambda: "should_skip")
        t1 >> t2
        dag.add_task(t1)
        dag.add_task(t2)

        result = dag.run()
        self.assertEqual(result["status"], "failed")
        self.assertEqual(t2.status, TaskStatus.SKIPPED)

    def test_task_count(self):
        dag = DAG("test")
        dag.add_task(Task("a"))
        dag.add_task(Task("b"))
        self.assertEqual(dag.task_count, 2)

    def test_reset(self):
        dag = DAG("test")
        t = Task("a", callable_fn=lambda: 1)
        dag.add_task(t)
        dag.run()
        dag.reset()
        self.assertEqual(t.status, TaskStatus.PENDING)

    def test_run_count(self):
        dag = DAG("test")
        dag.add_task(Task("a", callable_fn=lambda: 1))
        dag.run()
        dag.reset()
        dag.run()
        self.assertEqual(dag.run_count, 2)

    def test_to_dict(self):
        dag = DAG("test", schedule="0 * * * *", description="test dag")
        dag.add_task(Task("a"))
        d = dag.to_dict()
        self.assertEqual(d["dag_id"], "test")
        self.assertIn("a", d["tasks"])


class TestScheduler(unittest.TestCase):

    def setUp(self):
        self.scheduler = Scheduler()
        self.dag = DAG("test_dag")
        self.dag.add_task(Task("t1", callable_fn=lambda: "ok"))
        self.scheduler.register_dag(self.dag)

    def test_register_and_trigger(self):
        result = self.scheduler.trigger("test_dag")
        self.assertIsNotNone(result)
        self.assertEqual(result["status"], "success")

    def test_pause_prevents_trigger(self):
        self.scheduler.pause_dag("test_dag")
        result = self.scheduler.trigger("test_dag")
        self.assertIsNone(result)

    def test_resume_after_pause(self):
        self.scheduler.pause_dag("test_dag")
        self.scheduler.resume_dag("test_dag")
        result = self.scheduler.trigger("test_dag")
        self.assertIsNotNone(result)

    def test_trigger_nonexistent_raises(self):
        with self.assertRaises(ValueError):
            self.scheduler.trigger("nonexistent")

    def test_trigger_all_active(self):
        dag2 = DAG("dag2")
        dag2.add_task(Task("t2", callable_fn=lambda: "ok2"))
        self.scheduler.register_dag(dag2)

        results = self.scheduler.trigger_all_active()
        self.assertEqual(len(results), 2)

    def test_list_dags(self):
        dags = self.scheduler.list_dags()
        self.assertEqual(len(dags), 1)
        self.assertEqual(dags[0]["dag_id"], "test_dag")

    def test_execution_history(self):
        self.scheduler.trigger("test_dag")
        history = self.scheduler.execution_history("test_dag")
        self.assertEqual(len(history), 1)

    def test_trigger_count(self):
        self.scheduler.trigger("test_dag")
        self.scheduler.trigger("test_dag")
        self.assertEqual(self.scheduler.trigger_count, 2)

    def test_unregister(self):
        self.scheduler.unregister_dag("test_dag")
        self.assertEqual(self.scheduler.dag_count, 0)


class TestMetricsCollector(unittest.TestCase):

    def setUp(self):
        self.metrics = MetricsCollector()

    def test_increment_counter(self):
        self.metrics.increment("events", 10)
        self.metrics.increment("events", 5)
        self.assertEqual(self.metrics.get_counter("events"), 15)

    def test_set_gauge(self):
        self.metrics.set_gauge("throughput", 1500.0)
        self.assertEqual(self.metrics.get_gauge("throughput"), 1500.0)

    def test_histogram_stats(self):
        for v in [10, 20, 30, 40, 50]:
            self.metrics.record_histogram("latency", v)
        stats = self.metrics.get_histogram_stats("latency")
        self.assertEqual(stats["count"], 5)
        self.assertEqual(stats["min"], 10)
        self.assertEqual(stats["max"], 50)
        self.assertEqual(stats["mean"], 30)

    def test_threshold_alert(self):
        self.metrics.set_threshold("error_rate", 0.05)
        self.metrics.set_gauge("error_rate", 0.1)
        alerts = self.metrics.get_alerts()
        self.assertEqual(len(alerts), 1)
        self.assertIn("error_rate", alerts[0]["metric"])

    def test_timeseries(self):
        self.metrics.set_gauge("cpu", 50.0)
        self.metrics.set_gauge("cpu", 60.0)
        series = self.metrics.get_timeseries("cpu")
        self.assertEqual(len(series), 2)

    def test_snapshot(self):
        self.metrics.increment("events", 5)
        self.metrics.set_gauge("load", 0.8)
        snap = self.metrics.snapshot()
        self.assertEqual(snap["counters"]["events"], 5)
        self.assertEqual(snap["gauges"]["load"], 0.8)

    def test_reset(self):
        self.metrics.increment("events", 5)
        self.metrics.reset()
        self.assertEqual(self.metrics.get_counter("events"), 0)


class TestDashboardProvider(unittest.TestCase):

    def setUp(self):
        self.metrics = MetricsCollector()
        self.dashboard = DashboardProvider(self.metrics)

    def test_register_and_get_panel(self):
        self.dashboard.register_panel(
            "throughput", "Throughput", ["events_ingested"], "timeseries"
        )
        data = self.dashboard.get_panel_data("throughput")
        self.assertIsNotNone(data)
        self.assertEqual(data["title"], "Throughput")

    def test_get_nonexistent_panel(self):
        self.assertIsNone(self.dashboard.get_panel_data("nope"))

    def test_overview(self):
        self.metrics.increment("events_ingested", 100)
        overview = self.dashboard.get_overview()
        self.assertIn("snapshot", overview)
        self.assertIn("panels", overview)

    def test_pipeline_health_healthy(self):
        self.metrics.increment("events_processed", 1000)
        self.metrics.increment("errors", 5)
        health = self.dashboard.get_pipeline_health()
        self.assertEqual(health["status"], "healthy")

    def test_pipeline_health_degraded(self):
        self.metrics.increment("events_processed", 100)
        self.metrics.increment("errors", 10)
        health = self.dashboard.get_pipeline_health()
        self.assertEqual(health["status"], "degraded")


class TestPipelineBuilder(unittest.TestCase):

    def test_build_full_pipeline(self):
        pipeline = (
            PipelineBuilder("test")
            .with_kafka()
            .with_consumer(["orders"])
            .with_cdc("db", "mysql")
            .with_dynamodb_stream("sessions")
            .with_stream_processor("sp1")
            .with_batch_processor("bp1")
            .with_data_lake()
            .with_schema_registry()
            .with_query_engine()
            .with_realtime_store()
            .with_pinot_store()
            .with_scheduler()
            .with_monitoring()
            .build()
        )
        self.assertEqual(pipeline.name, "test")
        self.assertIsNotNone(pipeline.producer)
        self.assertEqual(len(pipeline.consumers), 1)
        self.assertEqual(len(pipeline.cdc_connectors), 1)
        self.assertEqual(len(pipeline.dynamodb_streams), 1)
        self.assertEqual(len(pipeline.stream_processors), 1)
        self.assertEqual(len(pipeline.batch_processors), 1)
        self.assertIsNotNone(pipeline.data_lake)
        self.assertIsNotNone(pipeline.schema_registry)
        self.assertIsNotNone(pipeline.query_engine)
        self.assertIsNotNone(pipeline.realtime_store)
        self.assertIsNotNone(pipeline.pinot_store)
        self.assertIsNotNone(pipeline.scheduler)

    def test_pipeline_ingest(self):
        pipeline = PipelineBuilder("test").with_kafka().with_monitoring().build()
        results = pipeline.ingest("orders", [{"id": "1"}])
        self.assertEqual(len(results), 1)

    def test_pipeline_overview(self):
        pipeline = PipelineBuilder("test").with_kafka().with_monitoring().build()
        overview = pipeline.overview()
        self.assertEqual(overview["name"], "test")
        self.assertTrue(overview["components"]["producer"])


if __name__ == "__main__":
    unittest.main()
