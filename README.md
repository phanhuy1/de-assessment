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
