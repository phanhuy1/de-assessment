# DE Assessment — Full Project Guide

This document is a **from-scratch** walkthrough: architecture, schema, Airflow DAG, Kafka operations, environment variables, and operational commands. For a short overview, see [README.md](../README.md).

---

## Table of contents

1. [What this project does](#1-what-this-project-does)
2. [Prerequisites](#2-prerequisites)
3. [Start from scratch](#3-start-from-scratch)
4. [Architecture overview](#4-architecture-overview)
5. [Database schema design](#5-database-schema-design)
6. [Airflow DAG (batch pipeline)](#6-airflow-dag-batch-pipeline)
7. [Streaming (producer & consumer)](#7-streaming-producer--consumer)
8. [Environment variables reference](#8-environment-variables-reference)
9. [Kafka — commands & concepts](#9-kafka--commands--concepts)
10. [PostgreSQL — useful commands](#10-postgresql--useful-commands)
11. [Reset & benchmark](#11-reset--benchmark)
12. [Troubleshooting](#12-troubleshooting)

---

## 1. What this project does


| Layer                 | Role                                                                                                                                                |
| --------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Batch (Airflow)**   | Load full CSV → `staging_raw_events` → stored procedure → star schema (`dim_`*, `fact_event`). Scheduled daily; good for backfills.                 |
| **Streaming (Kafka)** | Producer sends one JSON message per CSV row to topic `events`. Consumer polls and **upserts** into Postgres (same star schema), **near-real-time**. |
| **SQL**               | `sql/schema.sql` (DDL + procedure), `sql/load.sql` (manual load), `sql/queries.sql` (analytics).                                                    |


Both producer and consumer are **standalone Python processes** (not Airflow tasks).

---

## 2. Prerequisites

- **Docker** + **Docker Compose v2**
- **Python 3.10+** (for streaming scripts and local tooling)
- **WSL2 / Linux / macOS** (paths below use Unix-style shells)

---

## 3. Start from scratch

### 3.1 Get the code

```bash
cd /path/to/de-assessment
```

### 3.2 Assessment CSV (required before Docker)

A minimal repo often **does not ship** `de_assessment_data.csv` (it may be gitignored). You must place the official dataset at the **project root** with this exact name:

```text
de_assessment_data.csv
```

`docker-compose.yml` bind-mounts this file into Airflow (`/opt/airflow/data/...`) and Postgres init. If the path is missing, Docker may create a **directory** named `de_assessment_data.csv` (bad) or fail to start — **always add the file before** `docker compose up`.

Point the streaming producer at the same file via `.env` (`CSV_PATH`, see `.env.example`).

### 3.3 Environment file

Copy the template and edit if needed:

```bash
cp .env.example .env
```

**Quote** values that contain spaces (e.g. `POSTGRES_DSN`).

Load in every terminal that runs producer/consumer:

```bash
cd /path/to/de-assessment
set -a
source .env
set +a
```

Without `source .env`, Python does **not** read `.env` automatically.

### 3.4 Start infrastructure

```bash
docker compose up -d
```

Expected (names may include a project prefix like `de-assessment-`):


| Service                                                  | Purpose                                                              |
| -------------------------------------------------------- | -------------------------------------------------------------------- |
| `postgres`                                               | Assessment DB: `assessment`, user `de`, password `de`, port **5432** |
| `postgres-airflow`                                       | Airflow metadata DB                                                  |
| `kafka`                                                  | Kafka broker, port **9092** on host                                  |
| `zookeeper`                                              | Required by this Kafka setup                                         |
| `airflow-webserver`, `airflow-scheduler`, `airflow-init` | Airflow 2.x                                                          |


**Airflow UI:** `http://localhost:8080` — default user/password often `airflow` / `airflow` (see your `docker-compose.yml`).

### 3.5 Airflow folder permissions (if init fails)

```bash
mkdir -p logs plugins dags
sudo chown -R 50000:0 logs plugins dags
sudo chmod -R 775 logs plugins dags
docker compose down && docker compose up -d
```

### 3.6 Initialize Postgres schema (assessment DB)

The assessment database is **not** always auto-loaded from `schema.sql`. Run once:

```bash
docker compose exec -T postgres psql -U de -d assessment -v ON_ERROR_STOP=1 -f /dev/stdin < sql/schema.sql
```

If your compose service is not named `postgres`, adjust (e.g. `docker compose ps`).

Or copy file into the container / use `docker exec` with `psql < sql/schema.sql` from host:

```bash
docker compose exec -T postgres psql -U de -d assessment < sql/schema.sql
```

Verify:

```bash
docker compose exec postgres psql -U de -d assessment -c "\dt"
```

### 3.7 Python virtualenv (streaming)

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 3.8 Kafka topic `events`

Create topic (single-broker dev: **replication-factor 1**; partition count is up to you, e.g. **3** for parallelism):

```bash
docker compose exec kafka kafka-topics \
  --bootstrap-server kafka:29092 \
  --create --if-not-exists \
  --topic events \
  --partitions 3 \
  --replication-factor 1
```

Use `**kafka:29092**` inside the Docker network; from the **host** use `**localhost:9092`** for Python clients.

### 3.8 Run streaming

**Terminal A — consumer:**

```bash
source .venv/bin/activate
set -a && source .env && set +a
python streaming/consumer.py
```

**Terminal B — producer:**

```bash
source .venv/bin/activate
set -a && source .env && set +a
python streaming/producer.py
```

### 3.10 Run batch DAG

1. Open Airflow UI → enable DAG `**assessment_batch_pipeline**`.
2. Trigger manually.
3. Verify: `SELECT COUNT(*) FROM fact_event;` on `assessment`.

---

## 4. Architecture overview

```
CSV (de_assessment_data.csv)
        │
        ├────────────────── Airflow DAG ──────────────────┐
        │  TRUNCATE staging → COPY → CALL procedure       │
        └─────────────────────────────────────────────────┘
        │
        └────────────────── Producer ──► Kafka topic events ──► Consumer ──► Postgres
```

- **Batch** and **streaming** can both write to the same tables; `fact_event` is upserted on `**event_id` (UUID)**.
- **Two Postgres instances** in compose: `**assessment`** (your data) vs `**postgres-airflow**` (Airflow metadata only).

---

## 5. Database schema design

### 5.1 Modelling choice: star schema

- **Dimensions** (`dim_*`): slowly changing reference data (zones, vendors, event types, etc.).
- **Fact** (`fact_event`): one row per business event, **grain = one ride/event**, keyed by `**event_id` (UUID)**.
- **Staging** (`staging_raw_events`): text columns mirroring the CSV for fast **COPY** in the batch path.

### 5.2 Dimension tables (keys)


| Table                | Natural / business key                                |
| -------------------- | ----------------------------------------------------- |
| `dim_zone`           | `zone_id` (PK)                                        |
| `dim_destination`    | `destination_id` (PK)                                 |
| `dim_rate_type`      | `rate_type_id` (PK)                                   |
| `dim_entity`         | `entity_id` (PK, BIGINT)                              |
| `dim_vendor`         | `vendor_id` (PK)                                      |
| `dim_payment_method` | `payment_method_id` (SERIAL), unique `payment_method` |
| `dim_event_type`     | `event_type_id` (SERIAL), unique `event_type`         |


### 5.3 Fact table

`fact_event` holds measures (`duration_seconds`, `value`, `total_value`, …) and **FKs** to all required dimensions. `**event_id` UUID** is the primary key (idempotent upserts).

### 5.4 Batch transform

Procedure `**transform_staging_to_analytics()`** (in `sql/schema.sql`):

1. Builds/merges dimensions from **distinct** staging values.
2. Inserts/updates `**fact_event`** from staging (deduplication logic is defined in the procedure; see file for details).

The file is written to be **re-runnable** (e.g. `CREATE OR REPLACE PROCEDURE`, `CREATE TABLE IF NOT EXISTS`) for Airflow.

### 5.5 Streaming path

The consumer **parses JSON**, ensures dimension rows exist, then `**INSERT ... ON CONFLICT (event_id) DO UPDATE`** into `fact_event` (see `streaming/consumer.py`).

### 5.6 Analytics queries

See `**sql/queries.sql**` (monthly revenue by zone, vendor ranking last 30 days).

---

## 6. Airflow DAG (batch pipeline)

### 6.1 DAG identity


| Property       | Value                             |
| -------------- | --------------------------------- |
| **DAG ID**     | `assessment_batch_pipeline`       |
| **File**       | `dags/pipeline.py`                |
| **Schedule**   | `@daily`                          |
| **Start date** | `2024-01-01` (UTC)                |
| **Catchup**    | `False`                           |
| **Tags**       | `assessment`, `batch`, `postgres` |


### 6.2 Task graph

```
truncate_and_load_staging  >>  transform_to_analytics
```


| Task ID                     | What it does                                                                                                  |
| --------------------------- | ------------------------------------------------------------------------------------------------------------- |
| `truncate_and_load_staging` | `TRUNCATE staging_raw_events`, then `**COPY**` from CSV into staging (header format).                         |
| `transform_to_analytics`    | Reads `schema.sql` from disk, executes it (idempotent DDL), then `**CALL transform_staging_to_analytics()**`. |


### 6.3 Airflow environment variables (inside containers)


| Variable                   | Default                                                         | Meaning                                                                             |
| -------------------------- | --------------------------------------------------------------- | ----------------------------------------------------------------------------------- |
| `PIPELINE_CSV_PATH`        | `/opt/airflow/data/de_assessment_data.csv`                      | CSV path **inside** the Airflow container.                                          |
| `PIPELINE_SCHEMA_SQL_PATH` | `/opt/airflow/sql/schema.sql`                                   | Schema + procedure SQL path (repo mounts `./sql` → `/opt/airflow/sql`).             |
| `ASSESSMENT_PG_DSN`        | `host=postgres port=5432 dbname=assessment user=de password=de` | Connection to **assessment** Postgres (host `postgres` is the Docker service name). |


Override in `docker-compose.yml` under the Airflow service `environment:` if needed.

### 6.4 Mounts (typical)

- `./dags` → `/opt/airflow/dags`
- `./sql` → `/opt/airflow/sql` (read-only)
- `./de_assessment_data.csv` → `/opt/airflow/data/de_assessment_data.csv`

If the CSV or schema path is wrong, the DAG tasks fail with `FileNotFoundError`.

---

## 7. Streaming (producer & consumer)

### 7.1 Producer behaviour

- Reads `**de_assessment_data.csv`** (or `CSV_PATH`).
- One CSV row → **one** `KafkaProducer.send()` (one message).
- Optional **delay** after each row: `PRODUCER_DELAY_SEC`.
- Optional **sync** after each send: `PRODUCER_SYNC_PER_MESSAGE=true` (waits for broker ack).
- `acks` must be `**0`**, `**1**` (integer), or `**all**` — see [§8](#8-environment-variables-reference).

### 7.2 Consumer behaviour

- Subscribes to `**KAFKA_TOPIC**` with `**KAFKA_GROUP_ID**`.
- `**enable_auto_commit=False**` — offsets committed **manually** after successful processing (aligned with DB commits).
- `**auto_offset_reset=earliest`** when no group offset exists.
- **Multi-worker**: `CONSUMER_WORKERS` > 1 spawns processes; with multiple workers, Postgres uses **per-message commits** + deadlock retry (see code comments).
- **Warm cache**: optional preload of dimension keys from DB to reduce SQL per message.

---

## 8. Environment variables reference

### 8.1 Shared / connection


| Variable                  | Default                                                          | Used by                                                       |
| ------------------------- | ---------------------------------------------------------------- | ------------------------------------------------------------- |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092`                                                 | Producer, consumer                                            |
| `KAFKA_TOPIC`             | `events`                                                         | Producer, consumer                                            |
| `KAFKA_GROUP_ID`          | `assessment-events-consumer`                                     | Consumer                                                      |
| `CSV_PATH`                | `<project>/de_assessment_data.csv`                               | Producer                                                      |
| `POSTGRES_DSN`            | `host=localhost port=5432 dbname=assessment user=de password=de` | Consumer (must be **quoted** in `.env` if it contains spaces) |


### 8.2 Producer


| Variable                      | Default    | Description                                                                 |
| ----------------------------- | ---------- | --------------------------------------------------------------------------- |
| `PRODUCER_DELAY_SEC`          | `0.001`    | Seconds to sleep after each row (pacing).                                   |
| `PRODUCER_FLUSH_EVERY`        | `1`        | After N async sends, wait for all futures (ignored if sync per message).    |
| `PRODUCER_SYNC_PER_MESSAGE`   | `false`    | `true` = `future.get()` after every send.                                   |
| `PRODUCER_BATCH_SIZE`         | `262144`   | Producer batch size (bytes).                                                |
| `PRODUCER_LINGER_MS`          | `5`        | Wait up to N ms to fill batches.                                            |
| `PRODUCER_BUFFER_MEMORY`      | `33554432` | Producer buffer memory (bytes).                                             |
| `PRODUCER_COMPRESSION_TYPE`   | `gzip`     | `gzip`, `snappy`, `lz4`, `zstd`, or `none` / `off`.                         |
| `PRODUCER_ACKS`               | `1`        | `**0`**, `**1**`, or `**all**` (must coerce to int for `1`/`0` — see code). |
| `PRODUCER_ENABLE_IDEMPOTENCE` | `false`    | `true` forces `acks=all` and infinite retries (kafka-python rules).         |


### 8.3 Consumer


| Variable                        | Default  | Description                                                                                |
| ------------------------------- | -------- | ------------------------------------------------------------------------------------------ |
| `CONSUMER_COMMIT_EVERY`         | `100`    | Kafka offset commit every N successfully processed messages (paired with DB commit rules). |
| `CONSUMER_WORKERS`              | `1`      | Number of OS processes.                                                                    |
| `CONSUMER_DEADLOCK_RETRIES`     | `8`      | Retries on Postgres deadlock.                                                              |
| `CONSUMER_FETCH_MIN_BYTES`      | `65536`  | Fetch at least N bytes from broker (when possible).                                        |
| `CONSUMER_FETCH_MAX_WAIT_MS`    | `500`    | Broker wait before returning a partial fetch.                                              |
| `CONSUMER_MAX_POLL_RECORDS`     | `3000`   | Max records per `poll()`.                                                                  |
| `CONSUMER_MAX_POLL_INTERVAL_MS` | `600000` | Max ms between polls (slow processing).                                                    |
| `CONSUMER_POLL_TIMEOUT_MS`      | `3000`   | `poll(timeout_ms=...)`.                                                                    |
| `CONSUMER_PARTITION_ASSIGNMENT` | `sticky` | `sticky` uses Sticky assignor; other value = library default.                              |
| `CONSUMER_WARM_DIM_CACHE`       | `true`   | Preload dimension keys from DB on startup.                                                 |


### 8.4 Presets

**Assessment-style “one by one” producer (demo):**

```bash
PRODUCER_DELAY_SEC=0.01
PRODUCER_SYNC_PER_MESSAGE=true
PRODUCER_FLUSH_EVERY=1
PRODUCER_LINGER_MS=0
```

**Throughput (example):**

```bash
PRODUCER_DELAY_SEC=0
PRODUCER_SYNC_PER_MESSAGE=false
PRODUCER_FLUSH_EVERY=2000
PRODUCER_LINGER_MS=5
```

---

## 9. Kafka — commands & concepts

Inside Docker, use `**kafka:29092**` as bootstrap server. Replace `kafka` with your compose service name if different.

### 9.1 List topics

```bash
docker compose exec kafka kafka-topics --bootstrap-server kafka:29092 --list
```

### 9.2 Describe topic (partitions, replication)

```bash
docker compose exec kafka kafka-topics \
  --bootstrap-server kafka:29092 \
  --describe --topic events
```

### 9.3 Create topic

```bash
docker compose exec kafka kafka-topics \
  --bootstrap-server kafka:29092 \
  --create --if-not-exists \
  --topic events \
  --partitions 3 \
  --replication-factor 1
```

**Replication factor** cannot exceed the number of brokers (single broker → **1**).

### 9.4 Increase partition count (only add; cannot shrink)

```bash
docker compose exec kafka kafka-topics \
  --bootstrap-server kafka:29092 \
  --alter --topic events --partitions 6
```

Kafka **does not** support deleting a single partition from a topic — you only **add** partitions.

### 9.5 Delete topic

```bash
docker compose exec kafka kafka-topics \
  --bootstrap-server kafka:29092 \
  --delete --topic events
```

### 9.6 Consumer groups — list / describe

```bash
docker compose exec kafka kafka-consumer-groups \
  --bootstrap-server kafka:29092 --list

docker compose exec kafka kafka-consumer-groups \
  --bootstrap-server kafka:29092 \
  --group assessment-events-consumer \
  --describe
```

### 9.7 Reset offsets (consumer must be stopped)

Example: jump to end of log (skip backlog):

```bash
docker compose exec kafka kafka-consumer-groups \
  --bootstrap-server kafka:29092 \
  --group assessment-events-consumer \
  --topic events \
  --reset-offsets --to-latest \
  --execute
```

Example: read from beginning again:

```bash
docker compose exec kafka kafka-consumer-groups \
  --bootstrap-server kafka:29092 \
  --group assessment-events-consumer \
  --topic events \
  --reset-offsets --to-earliest \
  --execute
```

### 9.8 Message key

The producer uses `**event_id**` as the Kafka **key** so all events for the same id stay in the same partition (ordering per key).

---

## 10. PostgreSQL — useful commands

Connect (adjust container name):

```bash
docker compose exec postgres psql -U de -d assessment
```

**Counts:**

```sql
SELECT COUNT(*) FROM fact_event;
SELECT COUNT(*) FROM staging_raw_events;
```

**List tables:**

```sql
\dt
```

**Run a query file from host:**

```bash
docker compose exec -T postgres psql -U de -d assessment -f /dev/stdin < sql/queries.sql
```

---

## 11. Reset & benchmark

### 11.1 Truncate analytics data (keep tables)

Use a script that `TRUNCATE`s fact + dimensions + staging in a safe order with `RESTART IDENTITY CASCADE`, or run equivalent SQL.

After **TRUNCATE**, restart consumers if `**CONSUMER_WARM_DIM_CACHE=true`** so in-memory caches match the DB.

### 11.2 Reprocess Kafka from scratch

- Use a **new** `KAFKA_GROUP_ID`, or
- **Reset offsets** (see [§9.7](#97-reset-offsets-consumer-must-be-stopped)), or
- **Delete and recreate** the topic (data loss on topic).

---

## 12. Troubleshooting


| Symptom                                                         | What to check                                                                                      |
| --------------------------------------------------------------- | -------------------------------------------------------------------------------------------------- |
| `relation does not exist`                                       | Run `sql/schema.sql` on `assessment`.                                                              |
| Consumer shows `CONSUMER_COMMIT_EVERY=100` but `.env` says 1000 | `source .env` not run in that shell.                                                               |
| `CONSUMER_WORKERS` ignored                                      | Same: env not exported.                                                                            |
| `PRODUCER_ACKS` / struct errors                                 | Use `PRODUCER_ACKS=1` or `0` or `all` (not string `"1"` without code fix — project parses to int). |
| `Replication factor` > brokers                                  | Use `--replication-factor 1` for single broker.                                                    |
| Consumer group does not exist                                   | No consumer has joined that group yet; `describe` after starting consumer.                         |
| Airflow DAG fails: CSV missing                                  | Mount path and `PIPELINE_CSV_PATH`.                                                                |
| Airflow DAG fails: schema missing                               | Mount `./sql` and `PIPELINE_SCHEMA_SQL_PATH`.                                                      |


---

## Related files


| File                    | Purpose                       |
| ----------------------- | ----------------------------- |
| `README.md`             | Project overview              |
| `design.md`             | Scale-out / OLAP design notes |
| `sql/schema.sql`        | DDL + procedure               |
| `sql/queries.sql`       | Example analytics             |
| `dags/pipeline.py`      | Batch DAG                     |
| `streaming/producer.py` | Kafka producer                |
| `streaming/consumer.py` | Kafka consumer                |
| `docker-compose.yml`    | Local stack                   |


---

*.*