# Stream Processing Framework

A comprehensive stream processing framework inspired by Zomato's data platform architecture, modeling the end-to-end data pipeline that handles 450M+ Kafka messages per minute and 20 billion events per week.

## Architecture

The framework models all four parallel data pipelines from a food delivery platform:

```
Orders/Payments/Events
        │
        ▼
   ┌─────────┐
   │  Kafka   │  (450M+ msgs/min)
   └────┬────┘
        │
  ┌─────┼──────────┬───────────┐
  ▼     ▼          ▼           ▼
┌────┐ ┌─────┐  ┌──────┐  ┌──────┐
│ETL │ │ CDC │  │Dynamo│  │ App  │
│Batch│ │Flink│  │Streams│  │Events│
└──┬─┘ └──┬──┘  └──┬───┘  └──┬───┘
   │       │        │         │
   ▼       ▼        ▼         ▼
┌──────────────────────┐  ┌───────┬───────┐
│  S3 Data Lake        │  │ Druid │ Pinot │
│  (ORC + Iceberg)     │  │(RT)   │(OLAP) │
└──────────┬───────────┘  └───┬───┴───┬───┘
           │                  │       │
           ▼                  ▼       ▼
       ┌───────┐         ┌────────────────┐
       │ Trino │◄────────│   Dashboards   │
       │Queries│ federated│   Superset     │
       └───────┘         └────────────────┘
```

## Components

| Layer | Component | Description |
|-------|-----------|-------------|
| **Ingestion** | `KafkaProducer` | High-throughput event publishing with batching |
| **Ingestion** | `KafkaConsumer` | Consumer groups with offset management |
| **Ingestion** | `CDCConnector` | Debezium-style change data capture |
| **Ingestion** | `DynamoDBStream` | DynamoDB Streams with shard-based partitioning and change capture |
| **Processing** | `StreamProcessor` | Flink-style operator chaining (map, filter, key_by, window, aggregate) |
| **Processing** | `BatchProcessor` | Spark/Sqoop-style batch ETL with partitioning |
| **Processing** | Transforms | Composable transforms: Map, Filter, Aggregate, Window, Join |
| **Storage** | `DataLake` | S3-based storage with ORC format and partitioning |
| **Storage** | `IcebergTable` | Iceberg tables with snapshot isolation and time travel |
| **Storage** | `SchemaRegistry` | Schema versioning with compatibility checks |
| **Query** | `QueryEngine` | Trino-style federated queries across data sources |
| **Query** | `RealtimeStore` | Druid-style columnar store with sub-second aggregations |
| **Query** | `PinotStore` | Pinot-style OLAP with inverted indexes and fast point lookups |
| **Orchestration** | `DAG` / `Task` | Airflow-style directed acyclic graphs with dependency resolution |
| **Orchestration** | `Scheduler` | DAG scheduling, triggering, and execution history |
| **Monitoring** | `MetricsCollector` | Counters, gauges, histograms, and alerting |
| **Monitoring** | `DashboardProvider` | Dashboard data for Superset/Redash/Jupyter |

## Quick Start

```python
from src.pipeline import PipelineBuilder

pipeline = (
    PipelineBuilder("my_pipeline")
    .with_kafka(batch_size=100)
    .with_consumer(["orders", "payments"])
    .with_cdc("order_db", "mysql")
    .with_dynamodb_stream("user_sessions")
    .with_stream_processor("enrichment", parallelism=4)
    .with_batch_processor("etl", partition_size=500)
    .with_data_lake("/data/lake", "orc")
    .with_schema_registry()
    .with_query_engine()
    .with_realtime_store()
    .with_pinot_store()
    .with_scheduler()
    .with_monitoring()
    .build()
)

# Ingest events
pipeline.ingest("orders", [{"order_id": "1", "amount": 500, "city": "Mumbai"}])

# Store to data lake
pipeline.store("orders", [{"order_id": "1", "amount": 500}])

# Query
result = pipeline.query("orders", where=lambda r: r["amount"] > 300)

# Check health
print(pipeline.health())
```

## Running the Example

```bash
python -m examples.order_pipeline
```

## Running Tests

```bash
python -m unittest discover -s tests -v
```

## Project Structure

```
stream_processing/
├── config/
│   └── pipeline_config.yaml
├── src/
│   ├── ingestion/          # Kafka + CDC + DynamoDB Streams
│   ├── processing/         # Stream + Batch processors
│   ├── storage/            # Data lake + Schema registry
│   ├── query/              # Trino + Druid + Pinot engines
│   ├── orchestration/      # DAGs + Scheduler
│   ├── monitoring/         # Metrics + Dashboards
│   └── pipeline.py         # Main orchestrator
├── tests/                  # 167 unit tests
├── examples/
│   └── order_pipeline.py   # Zomato-style demo
└── README.md
```
