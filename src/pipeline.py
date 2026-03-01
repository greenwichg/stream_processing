"""Main pipeline orchestrator that wires all components together.

Provides a high-level API for building end-to-end data pipelines
that connect ingestion, processing, storage, querying, and monitoring.
"""

import yaml
from typing import Any, Callable

from src.ingestion.kafka_producer import KafkaProducer
from src.ingestion.kafka_consumer import KafkaConsumer
from src.ingestion.cdc_connector import CDCConnector
from src.ingestion.dynamodb_stream import DynamoDBStream
from src.processing.stream_processor import StreamProcessor
from src.processing.batch_processor import BatchProcessor
from src.storage.data_lake import DataLake
from src.storage.schema_registry import SchemaRegistry
from src.query.query_engine import QueryEngine
from src.query.realtime_store import RealtimeStore
from src.query.pinot_store import PinotStore
from src.orchestration.dag import DAG, Task
from src.orchestration.scheduler import Scheduler
from src.monitoring.metrics import MetricsCollector
from src.monitoring.dashboard import DashboardProvider


class PipelineBuilder:
    """Fluent builder for constructing data pipelines."""

    def __init__(self, name: str):
        self._name = name
        self._producer: KafkaProducer | None = None
        self._consumers: list[KafkaConsumer] = []
        self._cdc_connectors: list[CDCConnector] = []
        self._dynamodb_streams: list[DynamoDBStream] = []
        self._stream_processors: list[StreamProcessor] = []
        self._batch_processors: list[BatchProcessor] = []
        self._data_lake: DataLake | None = None
        self._schema_registry: SchemaRegistry | None = None
        self._query_engine: QueryEngine | None = None
        self._realtime_store: RealtimeStore | None = None
        self._pinot_store: PinotStore | None = None
        self._scheduler: Scheduler | None = None
        self._metrics: MetricsCollector | None = None

    def with_kafka(self, servers: list[str] | None = None,
                   batch_size: int = 1000) -> "PipelineBuilder":
        self._producer = KafkaProducer(
            bootstrap_servers=servers, batch_size=batch_size
        )
        return self

    def with_consumer(self, topics: list[str],
                      group_id: str = "default") -> "PipelineBuilder":
        consumer = KafkaConsumer(topics, group_id=group_id)
        self._consumers.append(consumer)
        return self

    def with_cdc(self, source_name: str,
                 source_type: str = "mysql") -> "PipelineBuilder":
        cdc = CDCConnector(source_name, source_type)
        self._cdc_connectors.append(cdc)
        return self

    def with_dynamodb_stream(self, table_name: str,
                             num_shards: int = 4) -> "PipelineBuilder":
        stream = DynamoDBStream(table_name)
        stream.enable(num_shards)
        self._dynamodb_streams.append(stream)
        return self

    def with_stream_processor(self, name: str,
                              parallelism: int = 1) -> "PipelineBuilder":
        sp = StreamProcessor(name, parallelism)
        self._stream_processors.append(sp)
        return self

    def with_batch_processor(self, name: str,
                             partition_size: int = 10000) -> "PipelineBuilder":
        bp = BatchProcessor(name, partition_size)
        self._batch_processors.append(bp)
        return self

    def with_data_lake(self, base_path: str = "/data/lake",
                       default_format: str = "orc") -> "PipelineBuilder":
        self._data_lake = DataLake(base_path, default_format)
        return self

    def with_schema_registry(self) -> "PipelineBuilder":
        self._schema_registry = SchemaRegistry()
        return self

    def with_query_engine(self) -> "PipelineBuilder":
        self._query_engine = QueryEngine(self._data_lake)
        return self

    def with_realtime_store(self,
                            segment_granularity_ms: int = 3600000
                            ) -> "PipelineBuilder":
        self._realtime_store = RealtimeStore(segment_granularity_ms)
        return self

    def with_pinot_store(self,
                         segment_flush_size: int = 50000) -> "PipelineBuilder":
        self._pinot_store = PinotStore(segment_flush_size)
        return self

    def with_scheduler(self) -> "PipelineBuilder":
        self._scheduler = Scheduler()
        return self

    def with_monitoring(self) -> "PipelineBuilder":
        self._metrics = MetricsCollector()
        return self

    def build(self) -> "Pipeline":
        return Pipeline(
            name=self._name,
            producer=self._producer,
            consumers=self._consumers,
            cdc_connectors=self._cdc_connectors,
            dynamodb_streams=self._dynamodb_streams,
            stream_processors=self._stream_processors,
            batch_processors=self._batch_processors,
            data_lake=self._data_lake,
            schema_registry=self._schema_registry,
            query_engine=self._query_engine,
            realtime_store=self._realtime_store,
            pinot_store=self._pinot_store,
            scheduler=self._scheduler,
            metrics=self._metrics,
        )


class Pipeline:
    """A fully wired data pipeline with all components."""

    def __init__(self, name: str,
                 producer: KafkaProducer | None = None,
                 consumers: list[KafkaConsumer] | None = None,
                 cdc_connectors: list[CDCConnector] | None = None,
                 dynamodb_streams: list[DynamoDBStream] | None = None,
                 stream_processors: list[StreamProcessor] | None = None,
                 batch_processors: list[BatchProcessor] | None = None,
                 data_lake: DataLake | None = None,
                 schema_registry: SchemaRegistry | None = None,
                 query_engine: QueryEngine | None = None,
                 realtime_store: RealtimeStore | None = None,
                 pinot_store: PinotStore | None = None,
                 scheduler: Scheduler | None = None,
                 metrics: MetricsCollector | None = None):
        self.name = name
        self.producer = producer
        self.consumers = consumers or []
        self.cdc_connectors = cdc_connectors or []
        self.dynamodb_streams = dynamodb_streams or []
        self.stream_processors = stream_processors or []
        self.batch_processors = batch_processors or []
        self.data_lake = data_lake
        self.schema_registry = schema_registry
        self.query_engine = query_engine
        self.realtime_store = realtime_store
        self.pinot_store = pinot_store
        self.scheduler = scheduler
        self.metrics = metrics or MetricsCollector()
        self.dashboard = DashboardProvider(self.metrics)

    def ingest(self, topic: str, events: list[dict]) -> list[dict]:
        if self.producer is None:
            raise RuntimeError("No Kafka producer configured")

        results = self.producer.send_batch(topic, events)
        self.metrics.increment("events_ingested", len(events))
        return results

    def process_stream(self, processor_name: str,
                       records: list[dict]) -> list[dict]:
        for sp in self.stream_processors:
            if sp.name == processor_name:
                results = sp.process(records)
                self.metrics.increment("events_processed", len(records))
                return results
        raise ValueError(f"Stream processor '{processor_name}' not found")

    def process_batch(self, processor_name: str, job_id: str,
                      source: str, sink: str,
                      data: list[dict],
                      transform_fn: Callable | None = None) -> list[dict]:
        for bp in self.batch_processors:
            if bp.name == processor_name:
                job = bp.create_job(job_id, source, sink, transform_fn)
                results = bp.run_job(job, data)
                self.metrics.increment("batch_records_processed", len(results))
                return results
        raise ValueError(f"Batch processor '{processor_name}' not found")

    def store(self, table: str, records: list[dict],
              partition_key: str | None = None) -> dict:
        if self.data_lake is None:
            raise RuntimeError("No data lake configured")

        result = self.data_lake.write(table, records, partition_key)
        self.metrics.increment("records_stored", len(records))
        return result

    def store_realtime(self, datasource: str,
                       events: list[dict]) -> int:
        if self.realtime_store is None:
            raise RuntimeError("No realtime store configured")

        count = self.realtime_store.ingest(datasource, events)
        self.metrics.increment("realtime_events_ingested", count)
        return count

    def store_pinot(self, table_name: str, records: list[dict]) -> int:
        if self.pinot_store is None:
            raise RuntimeError("No Pinot store configured")

        count = self.pinot_store.ingest(table_name, records)
        self.metrics.increment("pinot_events_ingested", count)
        return count

    def query(self, table: str, **kwargs) -> Any:
        if self.query_engine is None:
            raise RuntimeError("No query engine configured")

        result = self.query_engine.query(table, **kwargs)
        self.metrics.increment("queries_executed")
        return result

    def health(self) -> dict:
        return self.dashboard.get_pipeline_health()

    def overview(self) -> dict:
        return {
            "name": self.name,
            "components": {
                "producer": self.producer is not None,
                "consumers": len(self.consumers),
                "cdc_connectors": len(self.cdc_connectors),
                "dynamodb_streams": len(self.dynamodb_streams),
                "stream_processors": len(self.stream_processors),
                "batch_processors": len(self.batch_processors),
                "data_lake": self.data_lake is not None,
                "schema_registry": self.schema_registry is not None,
                "query_engine": self.query_engine is not None,
                "realtime_store": self.realtime_store is not None,
                "pinot_store": self.pinot_store is not None,
                "scheduler": self.scheduler is not None,
            },
            "health": self.health(),
        }

    @staticmethod
    def from_config(config_path: str) -> "Pipeline":
        with open(config_path) as f:
            config = yaml.safe_load(f)

        kafka_config = config.get("kafka", {})
        storage_config = config.get("storage", {})

        builder = PipelineBuilder(name="configured_pipeline")

        builder.with_kafka(
            servers=kafka_config.get("bootstrap_servers"),
            batch_size=kafka_config.get("batch_size", 1000),
        )

        topics = kafka_config.get("topics", {})
        if topics:
            builder.with_consumer(
                list(topics.values()),
                group_id=kafka_config.get("consumer_group", "default"),
            )

        lake_config = storage_config.get("data_lake", {})
        builder.with_data_lake(
            base_path=lake_config.get("base_path", "/data/lake"),
            default_format=lake_config.get("format", "orc"),
        )

        builder.with_schema_registry()
        builder.with_query_engine()
        builder.with_realtime_store()
        builder.with_scheduler()
        builder.with_monitoring()

        return builder.build()

    def __repr__(self) -> str:
        return f"Pipeline({self.name})"
