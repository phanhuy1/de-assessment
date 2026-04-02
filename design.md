# Scaling 100× with a 30-Second Query SLA

## What stays

- **Kafka (or compatible log) as the ingestion backbone** remains the right boundary between producers and the serving stack. Ordering and replay still matter for recovery; partitioning by `entity_id` or `event_id` shards load without changing the logical event model.
- **Postgres** can stay for **metadata, dimensions, operational state, and low-volume control-plane** data (users, job checkpoints, reference data). Mature tooling and SQL ergonomics justify keeping it in the picture.
- **Airflow (or another orchestrator)** still schedules batch **reconciliation**, **backfills**, **late data**, and **quality checks**. Batch does not disappear when streaming grows; it becomes the safety net.

## What changes

1. **Stream processing tier**: Move from “consumer writes directly to Postgres” to **Flink / Spark Structured Streaming / ksqlDB** (or a managed stream processor). The processor handles **deduplication, windowing, late events**, and **exactly-once or effectively-once** semantics toward sinks. Direct row-by-row inserts from a naive consumer will not survive 100× volume or strict latency targets.
2. **Serving store for interactive queries**: Add an **OLAP-optimized system** (ClickHouse, BigQuery, Snowflake, Druid, or Pinot) fed by the stream (and/or by object storage). These engines are built for **high ingest** and **sub-minute freshness** with **columnar storage** and **parallel scans**. Postgres remains a poor primary home for “billions of rows, dashboard latency under 30 seconds” at low cost.
3. **Lake + compaction**: Land raw events in **object storage** (S3/GCS) in **columnar formats** (Parquet, Iceberg, Delta). The lake is the **system of record** for replay, ML, and compliance; the warehouse/OLAP layer is a **materialized view** optimized for query latency.
4. **Ingest path**: Use **Kafka tiered storage / larger clusters**, **higher partition counts**, and **producer idempotence**. Add **dead-letter topics** and **rate-aware autoscaling** for consumers or stream tasks.
5. **Observability**: **End-to-end latency metrics** (event time → queryable time), **lag per partition**, and **SLA dashboards** become mandatory; alerting on consumer lag alone is insufficient.

## Trade-offs

| Choice | Upside | Downside |
|--------|--------|----------|
| OLAP / warehouse vs Postgres for facts | Fast scans, cheap storage at scale, built for freshness tiers | Another system to operate; sync semantics and schema evolution need discipline |
| Stream processor vs hand-rolled consumers | Stateful processing, windows, backpressure | Operational complexity; need expertise and capacity planning |
| Strong consistency everywhere | Easier reasoning | Higher latency and cost; often relaxed to **eventual consistency** with clear SLAs |
| Lake-first | Cheap retention, replay | Extra pipeline to keep warehouse “current”; **two paths** (stream + batch) unless unified (e.g. Flink + Iceberg) |

## Meeting “queryable within 30 seconds”

Target **p95 time from event timestamp to visibility in the query engine** under 30s: tune **Kafka retention and fetch**, **stream checkpoint interval**, **OLAP merge/refresh interval** (or micro-batch size), and **avoid synchronous Postgres** on the hot path. Validate with **black-box probes**: emit a canary event and measure time until it appears in a representative dashboard query.

In short: **keep Kafka and orchestration**, **replace direct-to-Postgres hot paths with stream processing + OLAP**, and **use the lake for scale and replay**—accepting more moving parts in exchange for throughput and predictable query latency.
