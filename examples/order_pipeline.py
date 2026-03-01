"""Zomato-style order processing pipeline demo.

Simulates the end-to-end data flow when a user clicks "Place Order":
1. Order events hit Kafka
2. Four parallel pipelines process the data
3. Data lands in S3 data lake with Iceberg tables
4. Trino queries the lake, Druid serves real-time analytics
5. Dashboards display insights

Usage:
    python -m examples.order_pipeline
"""

import random
import time
import uuid

from src.pipeline import PipelineBuilder
from src.ingestion.cdc_connector import CDCConnector, OperationType
from src.processing.transforms import MapTransform, FilterTransform
from src.orchestration.dag import DAG, Task


def generate_order_event() -> dict:
    """Generate a simulated order event."""
    cities = ["Mumbai", "Delhi", "Bangalore", "Hyderabad", "Chennai", "Pune"]
    items = ["Biryani", "Pizza", "Burger", "Dosa", "Pasta", "Sushi", "Thali"]
    return {
        "order_id": str(uuid.uuid4()),
        "user_id": f"user_{random.randint(1, 100000)}",
        "restaurant_id": f"rest_{random.randint(1, 5000)}",
        "item": random.choice(items),
        "city": random.choice(cities),
        "amount": round(random.uniform(100, 2000), 2),
        "timestamp": time.time(),
        "status": "placed",
    }


def generate_payment_event(order: dict) -> dict:
    """Generate a payment event for an order."""
    return {
        "payment_id": str(uuid.uuid4()),
        "order_id": order["order_id"],
        "amount": order["amount"],
        "method": random.choice(["UPI", "Card", "Wallet", "COD"]),
        "status": "success",
        "timestamp": time.time(),
    }


def generate_app_event(event_type: str) -> dict:
    """Generate an app interaction event."""
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "user_id": f"user_{random.randint(1, 100000)}",
        "screen": random.choice(["home", "search", "restaurant", "cart", "tracking"]),
        "platform": random.choice(["android", "ios", "web"]),
        "city": random.choice(["Mumbai", "Delhi", "Bangalore"]),
        "timestamp": time.time(),
    }


def run_pipeline():
    """Run the full order processing pipeline demo."""
    print("=" * 60)
    print("Zomato-Style Order Processing Pipeline")
    print("=" * 60)

    # --- Build the pipeline ---
    pipeline = (
        PipelineBuilder("zomato_order_pipeline")
        .with_kafka(batch_size=100)
        .with_consumer(["orders", "payments", "app_events", "cdc_events"])
        .with_cdc("order_db", "mysql")
        .with_dynamodb_stream("user_sessions", num_shards=4)
        .with_stream_processor("order_enrichment", parallelism=4)
        .with_stream_processor("realtime_analytics", parallelism=2)
        .with_batch_processor("etl_processor", partition_size=500)
        .with_data_lake("/data/zomato", "orc")
        .with_schema_registry()
        .with_query_engine()
        .with_realtime_store(segment_granularity_ms=3600000)
        .with_pinot_store()
        .with_scheduler()
        .with_monitoring()
        .build()
    )

    # --- Register schemas ---
    pipeline.schema_registry.register("orders", {
        "order_id": "string",
        "user_id": "string",
        "restaurant_id": "string",
        "item": "string",
        "city": "string",
        "amount": "float",
        "timestamp": "float",
        "status": "string",
    })

    # --- Create Iceberg tables ---
    pipeline.data_lake.create_table("orders", {
        "order_id": "string",
        "user_id": "string",
        "city": "string",
        "amount": "float",
        "item": "string",
    }, partition_by=["city"])

    pipeline.data_lake.create_table("payments", {
        "payment_id": "string",
        "order_id": "string",
        "amount": "float",
        "method": "string",
    })

    # --- Configure stream processors ---
    order_processor = pipeline.stream_processors[0]
    order_processor.map("enrich_order", lambda r: {
        **r,
        "processed_at": time.time(),
        "region": "west" if r.get("city") in ["Mumbai", "Pune"] else "other",
    })
    order_processor.filter("high_value", lambda r: r.get("amount", 0) > 200)

    analytics_processor = pipeline.stream_processors[1]
    analytics_processor.key_by("city")
    analytics_processor.aggregate(
        "city_order_count",
        key_fn=lambda r: r.get("city", "unknown"),
        init_fn=lambda: {"count": 0, "total_amount": 0},
        reduce_fn=lambda state, r: {
            "count": state["count"] + 1,
            "total_amount": state["total_amount"] + r.get("amount", 0),
        },
    )

    # --- Configure CDC ---
    cdc = pipeline.cdc_connectors[0]
    cdc.register_table("orders")
    cdc.register_table("users")

    # --- Set up monitoring ---
    pipeline.metrics.set_threshold("error_rate", 0.01)
    pipeline.dashboard.register_panel(
        "throughput", "Event Throughput",
        ["events_ingested", "events_processed"],
        "timeseries"
    )
    pipeline.dashboard.register_panel(
        "orders_by_city", "Orders by City",
        ["realtime_events_ingested"],
        "bar"
    )

    # === STEP 1: Simulate order placement ===
    print("\n[1] Simulating order events (Place Order)...")
    orders = [generate_order_event() for _ in range(100)]
    pipeline.ingest("orders", orders)
    print(f"    Ingested {len(orders)} orders to Kafka")

    # === STEP 2: Simulate payment events ===
    print("\n[2] Processing payment events...")
    payments = [generate_payment_event(o) for o in orders]
    pipeline.ingest("payments", payments)
    print(f"    Ingested {len(payments)} payments to Kafka")

    # === STEP 3: Pipeline 1 - Batch ETL (MySQL -> Sqoop -> S3) ===
    print("\n[3] Pipeline 1: Batch ETL (MySQL -> S3)...")
    batch_results = pipeline.process_batch(
        "etl_processor", "batch_etl_001", "mysql", "s3", orders,
        transform_fn=lambda records: [
            {k: v for k, v in r.items() if k != "timestamp"}
            for r in records
        ],
    )
    pipeline.store("orders_batch", batch_results, partition_key="2024-01-15")
    print(f"    Batch processed {len(batch_results)} records to S3")

    # === STEP 4: Pipeline 2 - CDC (MySQL -> Debezium -> Kafka -> Flink -> Iceberg) ===
    print("\n[4] Pipeline 2: CDC Real-time (MySQL -> Iceberg)...")
    cdc_events = []
    for order in orders[:20]:
        event = cdc.capture_insert("orders", order)
        cdc_events.append(event)

    # Simulate some order updates
    for order in orders[:5]:
        updated = {**order, "status": "delivered"}
        event = cdc.capture_update("orders", order, updated)
        cdc_events.append(event)

    enriched = pipeline.process_stream("order_enrichment",
                                       [e["after"] for e in cdc_events if e.get("after")])
    pipeline.store("orders", enriched)
    print(f"    CDC captured {len(cdc_events)} changes, stored {len(enriched)} to Iceberg")

    # === STEP 5: Pipeline 3 - DynamoDB Streams -> Spark -> S3 ===
    print("\n[5] Pipeline 3: DynamoDB Streams -> Spark -> S3...")
    dynamo_stream = pipeline.dynamodb_streams[0]

    # Simulate DynamoDB writes that produce stream events
    for _ in range(50):
        event = generate_app_event("session_start")
        dynamo_stream.put_item(event, partition_key="user_id")

    # Read stream records and extract new images (like a Spark consumer would)
    stream_records = dynamo_stream.get_records()
    new_images = dynamo_stream.extract_new_images(stream_records)

    # Spark processes and writes to S3
    pipeline.store("app_sessions", new_images, partition_key="2024-01-15")
    print(f"    DynamoDB stream captured {dynamo_stream.event_count} events "
          f"across {dynamo_stream.shard_count} shards")
    print(f"    Spark extracted {len(new_images)} records -> S3")

    # === STEP 6: Pipeline 4 - App Events (Kafka -> Flink -> Druid) ===
    print("\n[6] Pipeline 4: App Events -> Druid (Real-time)...")
    app_events = [generate_app_event(
        random.choice(["page_view", "click", "search", "add_to_cart", "order_placed"])
    ) for _ in range(200)]
    pipeline.ingest("app_events", app_events)
    pipeline.store_realtime("app_events", app_events)

    # Also push order data to Druid for real-time dashboards
    pipeline.store_realtime("orders_realtime", orders)
    print(f"    Ingested {len(app_events)} app events + {len(orders)} orders to Druid")

    # === STEP 6b: Pinot - User-facing analytics ===
    print("\n[6b] Pinot: User-facing analytics store...")
    pipeline.pinot_store.create_table(
        "order_analytics", table_type="REALTIME",
        time_column="timestamp",
        inverted_index_columns=["city", "item", "user_id"],
    )
    pipeline.store_pinot("order_analytics", orders)
    print(f"    Ingested {pipeline.pinot_store.table_size('order_analytics')} "
          f"orders to Pinot")

    # Register Pinot as a federated source for Trino
    pipeline.query_engine.register_source(
        "pinot_order_analytics",
        lambda table: pipeline.pinot_store.query_sql("order_analytics"),
    )

    # === STEP 7: Run aggregation analytics ===
    print("\n[7] Running real-time analytics...")
    city_stats = pipeline.process_stream("realtime_analytics", orders)
    print(f"    Computed aggregations for {len(city_stats)} city groups")

    # === STEP 8: Query the data lake (Trino) ===
    print("\n[8] Querying data lake with Trino...")
    result = pipeline.query(
        "orders",
        cluster="adhoc",
        where=lambda r: r.get("amount", 0) > 500,
        order_by="-amount",
        limit=10,
    )
    print(f"    Ad-hoc query: {result.row_count} high-value orders found")

    agg_result = pipeline.query_engine.aggregate_query(
        "orders", group_by="city", agg_field="amount",
        agg_fn="sum", cluster="reporting",
    )
    print(f"    Reporting query: Revenue by city ({agg_result.row_count} cities)")

    # === STEP 9: Real-time queries (Druid) ===
    print("\n[9] Querying Druid for real-time analytics...")
    top_items = pipeline.realtime_store.query_topn(
        "orders_realtime", dimension="item",
        metric="amount", n=5, aggregation="sum",
    )
    print(f"    Top 5 items by revenue:")
    for item in top_items:
        print(f"      {item.get('item', '?')}: Rs {item.get('sum_amount', 0):.0f}")

    city_orders = pipeline.realtime_store.query_group_by(
        "orders_realtime", dimensions=["city"],
        metric="amount", aggregation="count",
    )
    print(f"    Orders by city:")
    for city in sorted(city_orders, key=lambda c: c.get("count_amount", 0), reverse=True):
        print(f"      {city.get('city', '?')}: {city.get('count_amount', 0)} orders")

    # === STEP 9b: Pinot queries (user-facing analytics) ===
    print("\n[9b] Querying Pinot for user-facing analytics...")
    top_cities = pipeline.pinot_store.query_sql(
        "order_analytics", group_by="city", agg_fn="sum",
        agg_column="amount", order_by="-sum_amount", limit=5,
    )
    print(f"    Top 5 cities by revenue (Pinot):")
    for row in top_cities:
        print(f"      {row.get('city', '?')}: Rs {row.get('sum_amount', 0):.0f}")

    # Point lookup using inverted index
    lookups = pipeline.pinot_store.lookup("order_analytics", "item", "Biryani")
    print(f"    Pinot index lookup: {len(lookups)} Biryani orders found")

    # === STEP 9c: Trino federated query across Pinot + Data Lake ===
    print("\n[9c] Trino federated query (joins across sources)...")
    federated = pipeline.query_engine.query(
        "pinot_order_analytics",
        cluster="reporting",
        where=lambda r: r.get("amount", 0) > 500,
        limit=5,
    )
    print(f"    Trino -> Pinot: {federated.row_count} high-value orders via federated query")

    # === STEP 10: Dashboard ===
    print("\n[10] Pipeline Health Dashboard:")
    health = pipeline.health()
    print(f"     Status: {health['status']}")
    print(f"     Events ingested: {health['events_ingested']}")
    print(f"     Events processed: {health['events_processed']}")
    print(f"     Error rate: {health['error_rate']}")

    overview = pipeline.overview()
    print(f"\n     Components active: "
          f"{sum(1 for v in overview['components'].values() if v)}")

    # === Summary ===
    print("\n" + "=" * 60)
    print("Pipeline Summary")
    print("=" * 60)
    print(f"  Kafka messages produced: {pipeline.producer.sent_count}")
    print(f"  CDC events captured: {cdc.event_count}")
    print(f"  DynamoDB stream events: {dynamo_stream.event_count}")
    print(f"  Stream records processed: "
          f"{sum(sp.processed_count for sp in pipeline.stream_processors)}")
    print(f"  Batch records processed: "
          f"{sum(bp.total_processed for bp in pipeline.batch_processors)}")
    print(f"  Data lake tables: {len(pipeline.data_lake.list_tables())}")
    print(f"  Druid segments: {pipeline.realtime_store.segment_count}")
    print(f"  Pinot segments: {pipeline.pinot_store.segment_count}")
    print(f"  Trino queries: {pipeline.query_engine.query_count}")
    print("=" * 60)


if __name__ == "__main__":
    run_pipeline()
