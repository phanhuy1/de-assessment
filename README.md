# Data Engineer Assessment — Postgres, Airflow, Kafka

This project implements:

1. A **batch pipeline** orchestrated by Airflow (CSV → staging → star schema in Postgres)
2. A **streaming pipeline** using Kafka producer/consumer (near-real-time upserts to Postgres)
3. SQL analytics and architecture notes in `design.md`

**Full documentation (from scratch, schema, DAG, Kafka & Postgres commands, all env vars):** **[docs/PROJECT_GUIDE.md](docs/PROJECT_GUIDE.md)**

---

## DAG vs streaming

| | **Airflow DAG** (`assessment_batch_pipeline`) | **Kafka** (producer + consumer) |
|---|--------------------------------|-----------------------------------|
| **Role** | Scheduled batch load & transform | Continuous ingest |
| **Input** | Full CSV → `COPY` to staging | One row → one message → upsert |
| **Best for** | Backfills, reconciliation | Low-latency / streaming demo |

They are complementary: streaming gives freshness; the DAG gives deterministic full reloads.

---

## Trade-offs

**Batch DAG vs row-at-a-time consumer**

- **DAG (truncate + `COPY` + stored procedure):** One clear cut of the dataset, simple to reason about for backfills and audits. Cost is **downtime of “what’s in staging”** during the run and **batch latency** (daily or on trigger only), not per-event latency.
- **Streaming upsert:** Each event is applied as soon as the consumer processes it (subject to poll batching). You pay **continuous load** on Postgres and **consumer operational overhead**, but get **near-real-time** visibility and natural handling of trickle data.

**Single worker: batched DB commits vs multi-worker: per-message commits**

The consumer uses **two different commit strategies** (see `streaming/consumer.py`):

| Mode | When | DB behavior | Trade-off |
|------|------|-------------|-----------|
| **Batched commits** | `CONSUMER_WORKERS=1` (default) | Commit Postgres and Kafka offsets every **`CONSUMER_COMMIT_EVERY`** messages (unless the buffer flushes sooner). | **Higher throughput** (fewer commits, fewer fsync-heavy round trips). If the process crashes **after** some DB writes but **before** offset commit, Kafka may **redeliver** those messages; **`fact_event` upserts stay idempotent** on `event_id`, so duplicates are safe. |
| **Per-message DB transaction** | `CONSUMER_WORKERS` > 1 | After each successful upsert, **commit Postgres before the next message** (offset batching still uses `COMMIT_EVERY` for Kafka). | **Lower batch throughput** (more commits). **Safer under deadlock retries:** on deadlock you rollback **one row**, retry, and do not lose a large multi-row batch. Without per-message tx, a deadlock mid-batch would force rolling back **many** already-applied rows and complicate offset semantics. |

So: **one worker favors batching for speed**; **multiple workers favor row-by-row DB commits** to pair with deadlock handling and clear retry boundaries.

**Multiple consumer processes and deadlocks**

With **`CONSUMER_WORKERS` > 1**, several processes insert into the same **dimension** tables (`ON CONFLICT DO NOTHING`, etc.) while updating **`fact_event`**. Postgres can **deadlock** when transactions acquire locks in different orders. This implementation mitigates that by:

- **Consistent dimension touch order** inside one upsert (same sequence every time).
- **Deadlock detection**, **rollback**, **exponential backoff**, and **retries** (`CONSUMER_DEADLOCK_RETRIES`, default 8).

Trade-offs:

| Aspect | Upside | Downside |
|--------|--------|----------|
| **More workers** | Higher **parallel** ingest if partitions allow it (Kafka assigns partitions across the group). | **More deadlocks** in steady state if dimensions are “cold” (many first-seen keys); retries add **latency jitter** and **CPU** on Postgres. |
| **Workers vs partitions** | One partition is processed by at most one consumer in the group. | **Extra workers beyond partition count sit idle**—no throughput gain, only overhead. Prefer **`CONSUMER_WORKERS` ≤ topic partition count**. |
| **Retries** | Most deadlocks clear after backoff. | Under heavy contention, **retries cap out**; tune dimensions (preload), **reduce workers**, or move hot path to a **stream processor / merge** pattern (see `design.md`). |
| **Dimension cache warmup** (`CONSUMER_WARM_DIM_CACHE`) | Fewer dimension inserts in steady state → **fewer lock conflicts**. | After **TRUNCATE** or bulk dimension changes, **restart consumers** so caches match the database. |

**Summary:** batch Airflow loads optimize for **full-file correctness and simplicity**; the Kafka path trades **operational tuning** (workers, commits, deadlocks) for **latency and continuous ingest**. For this demo, **one consumer worker** is the simplest; scale out only with **enough partitions** and acceptance of **deadlock/retry** behavior—or evolve toward the architecture in `design.md`.

---

## Repository layout

| Path | Purpose |
|------|---------|
| `dags/pipeline.py` | Batch DAG |
| `sql/schema.sql` | DDL + `transform_staging_to_analytics()` |
| `sql/load.sql` | Manual load steps |
| `sql/queries.sql` | Example analytics |
| `streaming/producer.py` | CSV → Kafka topic `events` |
| `streaming/consumer.py` | Kafka → Postgres |
| `design.md` | Scale / OLAP direction |
| `docker-compose.yml` | Local stack |
| `docs/PROJECT_GUIDE.md` | **Complete guide** |
| `.env.example` | Template for local `.env` (copy to `.env`; `.env` is not committed) |

### What to commit (minimal repo)

Typical push includes: `dags/`, `sql/`, `streaming/`, `docs/`, `logs/` (only placeholder files — see `.gitignore`), `.env.example`, `design.md`, `docker-compose.yml`, `README.md`, `requirements.txt`, `.gitignore`.  
**`de_assessment_data.csv` is usually gitignored** (large / assessment-provided): clonees must **add the CSV** at the project root before `docker compose up` (see Quick start).

---

## Dataset (CSV)

Header order:

`event_id,event_timestamp,entity_id,zone_id,destination_id,vendor_id,event_type,rate_type,duration,passenger_count,value,sub_value,total_value,payment_method`

- `event_id` is UUID (fact primary key)
- `passenger_count` may appear as decimal text (e.g. `5.0`) and is stored as integer

---

## Quick start

**Prerequisites:** Docker Compose v2, Python 3.10+

**1. Clone the repo** and enter the directory.

**2. Add the assessment CSV** at the **repository root** as `de_assessment_data.csv` (same layout as the assessment dataset).  
`docker-compose.yml` bind-mounts this path for Airflow and Postgres; **`docker compose up` will fail or behave badly if the file is missing** (Docker may even create a directory with the wrong name).

**3. Local environment file**

```bash
cp .env.example .env
# Edit .env if needed (especially CSV_PATH and POSTGRES_DSN)
```

**4. Start infrastructure**

```bash
docker compose up -d
```

If Airflow fails on `logs/` permissions, see [docs/PROJECT_GUIDE.md](docs/PROJECT_GUIDE.md) (Airflow folder permissions).

**5. Schema (assessment DB, once)**

```bash
docker compose exec -T postgres psql -U de -d assessment < sql/schema.sql
```

**6. Python venv (streaming)**

```bash
python3 -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt
```

**7. Env in each terminal (producer/consumer)**

```bash
set -a && source .env && set +a
```

**8. Kafka topic** (example: 3 partitions, RF 1):

```bash
docker compose exec kafka kafka-topics --bootstrap-server kafka:29092 \
  --create --if-not-exists --topic events --partitions 3 --replication-factor 1
```

**9. Streaming:** run `python streaming/consumer.py` in one terminal and `python streaming/producer.py` in another (from project root with venv + `.env` loaded).

**10. Airflow:** UI at `http://localhost:8080` — enable and trigger DAG `assessment_batch_pipeline`.

Permissions / health checks / tuning tables / troubleshooting are in **[docs/PROJECT_GUIDE.md](docs/PROJECT_GUIDE.md)**.

---

## Design notes

See `design.md` for scaling (Kafka + orchestration, stream processing + OLAP, lake patterns).
