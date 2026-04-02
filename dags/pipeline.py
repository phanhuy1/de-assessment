"""
Daily batch pipeline: load CSV into staging, then transform into the analytics schema.

CSV must match staging column order (UUID event_id, destination_id, rate_type, etc.).
Idempotent: staging is truncated per run; facts upsert on event_id (UUID) via stored procedure.

Environment (Airflow container):
  PIPELINE_CSV_PATH, PIPELINE_SCHEMA_SQL_PATH, ASSESSMENT_PG_DSN — see docker-compose mounts.
"""

from __future__ import annotations

import logging
import os
from datetime import timedelta
from pathlib import Path

import pendulum
import psycopg2
from airflow import DAG
from airflow.operators.python import PythonOperator

logger = logging.getLogger(__name__)

CSV_PATH = Path(
    os.environ.get("PIPELINE_CSV_PATH", "/opt/airflow/data/de_assessment_data.csv")
)
SCHEMA_SQL_PATH = Path(
    os.environ.get("PIPELINE_SCHEMA_SQL_PATH", "/opt/airflow/sql/schema.sql")
)

PG_DSN = os.environ.get(
    "ASSESSMENT_PG_DSN",
    "host=postgres port=5432 dbname=assessment user=de password=de",
)


def truncate_and_load_staging(**context) -> None:
    """Airflow task: empty staging, then bulk-load the assessment CSV via PostgreSQL COPY.

    Luồng: TRUNCATE bảng tạm → COPY CSV (có header) vào ``staging_raw_events``.
    Chạy trong container Airflow; đường dẫn CSV lấy từ ``PIPELINE_CSV_PATH``.

    Args:
        **context: Airflow context dict (unused; kept for PythonOperator signature).

    Raises:
        FileNotFoundError: If ``CSV_PATH`` does not exist on the worker filesystem.
    """
    if not CSV_PATH.is_file():
        raise FileNotFoundError(
            f"CSV not found at {CSV_PATH}. Mount data/ or set PIPELINE_CSV_PATH."
        )

    conn = psycopg2.connect(PG_DSN)
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            logger.info("Truncating staging_raw_events (idempotent fresh load)")
            cur.execute("TRUNCATE staging_raw_events")
            logger.info("COPY from %s into staging_raw_events", CSV_PATH)
            with CSV_PATH.open("r", encoding="utf-8") as f:
                cur.copy_expert(
                    "COPY staging_raw_events FROM STDIN WITH (FORMAT csv, HEADER true)",
                    f,
                )
        logger.info("Staging load finished successfully")
    finally:
        conn.close()


def transform_to_analytics(**context) -> None:
    """Airflow task: apply ``schema.sql`` (idempotent DDL), then call stored procedure.

    Đảm bảo schema + procedure tồn tại, sau đó ``CALL transform_staging_to_analytics()``
    để đẩy dữ liệu từ staging lên các bảng dim và ``fact_event`` (upsert theo ``event_id``).

    Args:
        **context: Airflow context dict (unused).

    Raises:
        FileNotFoundError: If ``SCHEMA_SQL_PATH`` is missing.
        Exception: Any DB error; transaction is rolled back before re-raise.
    """
    conn = psycopg2.connect(PG_DSN)
    try:
        with conn.cursor() as cur:
            if not SCHEMA_SQL_PATH.is_file():
                raise FileNotFoundError(
                    f"schema.sql not found at {SCHEMA_SQL_PATH}. "
                    "This repo copies it to dags/sql/schema.sql for the team docker-compose mounts."
                )

            logger.info("Ensuring schema exists (running schema.sql; safe to re-run)")
            schema_sql = SCHEMA_SQL_PATH.read_text(encoding="utf-8")
            cur.execute(schema_sql)

            logger.info("Calling transform_staging_to_analytics()")
            cur.execute("CALL transform_staging_to_analytics()")
        conn.commit()
        logger.info("Transform committed; facts upserted by event_id (UUID)")
    except Exception:
        conn.rollback()
        logger.exception("Transform failed; transaction rolled back")
        raise
    finally:
        conn.close()


default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

# DAG: pipeline batch hằng ngày — bổ sung cho luồng Kafka real-time (consumer tự ghi fact).
with DAG(
    dag_id="assessment_batch_pipeline",
    default_args=default_args,
    description=(
        "Daily: CSV → staging → star schema (dims + fact). "
        "Vietnamese note: DAG này dùng cho backfill/reconcile; streaming xử lý near-real-time."
    ),
    schedule="@daily",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    tags=["assessment", "batch", "postgres"],
) as dag:
    # Task 1: làm sạch staging và nạp toàn bộ file CSV.
    load_staging = PythonOperator(
        task_id="truncate_and_load_staging",
        python_callable=truncate_and_load_staging,
    )
    # Task 2: chạy DDL an toàn + procedure transform.
    transform = PythonOperator(
        task_id="transform_to_analytics",
        python_callable=transform_to_analytics,
    )
    load_staging >> transform
