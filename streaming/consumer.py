#!/usr/bin/env python3
"""
Consume JSON events from Kafka topic 'events' and upsert into Postgres (assessment DB).
Near-real-time: batched commits. Idempotent on event_id (UUID). Standalone script (not Airflow).

Parallelism: set CONSUMER_WORKERS > 1 to spawn multiple OS processes (same KAFKA_GROUP_ID).
Kafka assigns each partition to at most one consumer in the group, so with 3 partitions and
3 workers you get ~1 partition per process and concurrent Postgres writes (each connection
serializes its own transactions). Use workers <= partition count for no idle consumers.

With multiple workers, dimension INSERTs can deadlock; the consumer uses sorted dimension
order, per-message DB commits (so a retry can replay one row), and deadlock retries.

Kafka fetch tuning (env): CONSUMER_FETCH_MIN_BYTES, CONSUMER_FETCH_MAX_WAIT_MS,
CONSUMER_MAX_POLL_RECORDS, CONSUMER_MAX_POLL_INTERVAL_MS, CONSUMER_POLL_TIMEOUT_MS.
Postgres: CONSUMER_WARM_DIM_CACHE preloads dimension keys so steady-state is mostly one
fact upsert per message (restart consumer after TRUNCATE so caches match the DB).
"""

from __future__ import annotations

import json
import logging
import multiprocessing
import os
import random
import signal
import sys
import time
import uuid
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Optional

import psycopg2
from psycopg2 import errorcodes
from kafka import KafkaConsumer
from kafka.errors import KafkaError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger(__name__)

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "events")
GROUP = os.environ.get("KAFKA_GROUP_ID", "assessment-events-consumer")
COMMIT_EVERY = int(os.environ.get("CONSUMER_COMMIT_EVERY", "100"))
WORKERS = int(os.environ.get("CONSUMER_WORKERS", "1"))
# One DB transaction per message when multiple workers run: avoids losing a whole batch on
# deadlock and allows safe retries. Single worker keeps batched commits for throughput.
PER_MESSAGE_DB_TX = WORKERS > 1
DEADLOCK_RETRIES = int(os.environ.get("CONSUMER_DEADLOCK_RETRIES", "8"))

# Process-local dimension caches (each multiprocessing worker has its own).
_seen_dest: set[int] = set()
_seen_entity: set[int] = set()
_seen_rate: set[int] = set()
_seen_vendor: set[int] = set()
_seen_zone: set[int] = set()
_event_type_id: dict[str, int] = {}
_payment_method_id: dict[str, int] = {}


def _int_env(name: str, default: int) -> int:
    """Return integer from ``os.environ[name]``, or ``default`` if unset/blank."""
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    return int(raw)


PG_DSN = os.environ.get(
    "POSTGRES_DSN",
    "host=localhost port=5432 dbname=assessment user=de password=de",
)

_shutdown = False


def _handle_signal(signum, frame) -> None:
    """Mark graceful shutdown so the poll loop exits after draining current work."""
    global _shutdown
    logger.info("Signal %s received, draining...", signum)
    _shutdown = True


def _parse_ts(raw: str) -> Optional[datetime]:
    """Parse event timestamp from CSV-style or ISO string; return UTC-aware ``datetime`` or None."""
    if not raw or not raw.strip():
        return None
    s = raw.strip()
    dt: Optional[datetime] = None
    try:
        dt = datetime.strptime(s, "%Y-%m-%d %H:%M:%S")
    except ValueError:
        try:
            dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        except ValueError:
            return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def _dec(raw: str) -> Optional[Decimal]:
    """Parse a decimal field; empty/invalid input becomes ``None``."""
    if raw is None or str(raw).strip() == "":
        return None
    try:
        return Decimal(str(raw).strip())
    except (InvalidOperation, ValueError):
        return None


def _int_opt(raw: str) -> int:
    """Parse integer-like field (e.g. passenger_count); blank or bad values become ``0``."""
    if raw is None or str(raw).strip() == "":
        return 0
    try:
        return int(float(str(raw).strip()))
    except ValueError:
        return 0


def _touch_dim_int(
    cur: Any, table: str, col: str, val: int, seen: set[int]
) -> None:
    """Insert dimension row if missing (ON CONFLICT DO NOTHING); skip when ``val`` is in ``seen``."""
    if val in seen:
        return
    cur.execute(
        f"INSERT INTO {table} ({col}) VALUES (%s) ON CONFLICT DO NOTHING",
        (val,),
    )
    seen.add(val)


def _ensure_event_type_id(cur: Any, event_type: str) -> int:
    """Resolve ``dim_event_type.event_type_id``, using process-local cache after first lookup."""
    cached = _event_type_id.get(event_type)
    if cached is not None:
        return cached
    cur.execute(
        """
        INSERT INTO dim_event_type (event_type) VALUES (%s)
        ON CONFLICT (event_type) DO NOTHING
        """,
        (event_type,),
    )
    cur.execute(
        "SELECT event_type_id FROM dim_event_type WHERE event_type = %s",
        (event_type,),
    )
    row = cur.fetchone()
    if not row:
        raise RuntimeError("event_type row missing after upsert")
    _event_type_id[event_type] = row[0]
    return row[0]


def _ensure_payment_method_id(cur: Any, payment_method: str) -> int:
    """Resolve ``dim_payment_method.payment_method_id`` with local cache (same pattern as event type)."""
    cached = _payment_method_id.get(payment_method)
    if cached is not None:
        return cached
    cur.execute(
        """
        INSERT INTO dim_payment_method (payment_method) VALUES (%s)
        ON CONFLICT (payment_method) DO NOTHING
        """,
        (payment_method,),
    )
    cur.execute(
        "SELECT payment_method_id FROM dim_payment_method WHERE payment_method = %s",
        (payment_method,),
    )
    row = cur.fetchone()
    if not row:
        raise RuntimeError("payment_method row missing after upsert")
    _payment_method_id[payment_method] = row[0]
    return row[0]


def _warm_dimension_caches(conn) -> None:
    """Preload dimension PKs into process-local sets/dicts (unless CONSUMER_WARM_DIM_CACHE is off).

    Sau TRUNCATE dim hoặc bulk load, nên restart consumer để cache khớp DB.
    """
    if os.environ.get("CONSUMER_WARM_DIM_CACHE", "true").lower() not in (
        "1",
        "true",
        "yes",
    ):
        return
    with conn.cursor() as cur:
        cur.execute("SELECT destination_id FROM dim_destination")
        _seen_dest.update(r[0] for r in cur.fetchall())
        cur.execute("SELECT entity_id FROM dim_entity")
        _seen_entity.update(r[0] for r in cur.fetchall())
        cur.execute("SELECT rate_type_id FROM dim_rate_type")
        _seen_rate.update(r[0] for r in cur.fetchall())
        cur.execute("SELECT vendor_id FROM dim_vendor")
        _seen_vendor.update(r[0] for r in cur.fetchall())
        cur.execute("SELECT zone_id FROM dim_zone")
        _seen_zone.update(r[0] for r in cur.fetchall())
        cur.execute("SELECT event_type_id, event_type FROM dim_event_type")
        for eid, name in cur.fetchall():
            _event_type_id[name] = eid
        cur.execute("SELECT payment_method_id, payment_method FROM dim_payment_method")
        for pid, name in cur.fetchall():
            _payment_method_id[name] = pid
    conn.commit()


def upsert_event(conn, row: dict[str, Any]) -> None:
    """Validate JSON row, ensure dims, then INSERT ... ON CONFLICT UPDATE ``fact_event``."""
    raw_eid = str(row.get("event_id", "")).strip()
    if not raw_eid:
        raise ValueError("missing event_id")
    try:
        event_id = uuid.UUID(raw_eid)
    except ValueError as e:
        raise ValueError("event_id must be a UUID") from e

    ts = _parse_ts(str(row.get("event_timestamp", "")))
    if ts is None:
        raise ValueError("invalid event_timestamp")

    entity_id = str(row.get("entity_id", "")).strip()
    zone_id = str(row.get("zone_id", "")).strip()
    destination_id = str(row.get("destination_id", "")).strip()
    vendor_id = str(row.get("vendor_id", "")).strip()
    rate_type = str(row.get("rate_type", "")).strip()
    if not entity_id or not zone_id or not destination_id or not vendor_id or not rate_type:
        raise ValueError(
            "missing entity_id, zone_id, destination_id, vendor_id, or rate_type"
        )

    event_type = str(row.get("event_type", "") or "").strip() or "UNKNOWN"
    payment_method = str(row.get("payment_method", "") or "").strip() or "UNKNOWN"

    zid = int(zone_id)
    dest_id = int(destination_id)
    vid = int(vendor_id)
    rt_id = int(rate_type)
    entity_key = int(entity_id)

    duration = _dec(str(row.get("duration", "")))
    value = _dec(str(row.get("value", "")))
    sub_value = _dec(str(row.get("sub_value", "")))
    total_value = _dec(str(row.get("total_value", "")))
    pax = _int_opt(str(row.get("passenger_count", "")))

    # Lock order: destination → entity → event_type → payment → rate → vendor → zone.
    # Skip INSERTs when warm-cache / seen-set already has the key (steady state ≈ fact upsert only).
    with conn.cursor() as cur:
        _touch_dim_int(cur, "dim_destination", "destination_id", dest_id, _seen_dest)
        _touch_dim_int(cur, "dim_entity", "entity_id", entity_key, _seen_entity)
        event_type_id = _ensure_event_type_id(cur, event_type)
        payment_method_id = _ensure_payment_method_id(cur, payment_method)
        _touch_dim_int(cur, "dim_rate_type", "rate_type_id", rt_id, _seen_rate)
        _touch_dim_int(cur, "dim_vendor", "vendor_id", vid, _seen_vendor)
        _touch_dim_int(cur, "dim_zone", "zone_id", zid, _seen_zone)

        cur.execute(
            """
            INSERT INTO fact_event (
                event_id, event_timestamp, entity_id, zone_id, destination_id, vendor_id,
                event_type_id, rate_type_id, duration_seconds, value, sub_value, total_value,
                payment_method_id, passenger_count
            )
            VALUES (
                %s, %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s, %s,
                %s, %s
            )
            ON CONFLICT (event_id) DO UPDATE SET
                event_timestamp = EXCLUDED.event_timestamp,
                entity_id = EXCLUDED.entity_id,
                zone_id = EXCLUDED.zone_id,
                destination_id = EXCLUDED.destination_id,
                vendor_id = EXCLUDED.vendor_id,
                event_type_id = EXCLUDED.event_type_id,
                rate_type_id = EXCLUDED.rate_type_id,
                duration_seconds = EXCLUDED.duration_seconds,
                value = EXCLUDED.value,
                sub_value = EXCLUDED.sub_value,
                total_value = EXCLUDED.total_value,
                payment_method_id = EXCLUDED.payment_method_id,
                passenger_count = EXCLUDED.passenger_count
            """,
            (
                str(event_id),
                ts,
                entity_key,
                zid,
                dest_id,
                vid,
                event_type_id,
                rt_id,
                duration,
                value,
                sub_value,
                total_value,
                payment_method_id,
                pax,
            ),
        )


def _is_deadlock(exc: BaseException) -> bool:
    """Return True if ``exc`` is a Postgres deadlock (40P01)."""
    return isinstance(exc, psycopg2.Error) and getattr(
        exc, "pgcode", None
    ) == errorcodes.DEADLOCK_DETECTED


def _upsert_with_retry(conn, row: dict[str, Any]) -> None:
    """Call ``upsert_event``; on deadlock, rollback, backoff, and retry up to ``DEADLOCK_RETRIES``."""
    last: Optional[psycopg2.Error] = None
    for attempt in range(DEADLOCK_RETRIES):
        try:
            upsert_event(conn, row)
            return
        except psycopg2.Error as e:
            last = e
            if not _is_deadlock(e):
                raise
            conn.rollback()
            time.sleep(0.02 * (2**attempt) + random.random() * 0.02)
    if last is not None:
        raise last
    raise RuntimeError("deadlock retry loop exited unexpectedly")


def _kafka_consumer_kwargs() -> dict[str, Any]:
    """Build extra ``KafkaConsumer`` kwargs: fetch tuning and optional sticky partition assignor."""
    cfg: dict[str, Any] = {
        "fetch_min_bytes": _int_env("CONSUMER_FETCH_MIN_BYTES", 65536),
        "fetch_max_wait_ms": _int_env("CONSUMER_FETCH_MAX_WAIT_MS", 500),
        "max_poll_records": _int_env("CONSUMER_MAX_POLL_RECORDS", 3000),
        "max_poll_interval_ms": _int_env("CONSUMER_MAX_POLL_INTERVAL_MS", 600000),
    }
    strat = os.environ.get("CONSUMER_PARTITION_ASSIGNMENT", "sticky").lower().strip()
    if strat == "sticky":
        from kafka.coordinator.assignors.sticky.sticky_assignor import (
            StickyPartitionAssignor,
        )

        cfg["partition_assignment_strategy"] = (StickyPartitionAssignor,)
    return cfg


def run_consumer(worker_id: int) -> int:
    """Single worker loop: poll Kafka, upsert Postgres, commit offsets (batched or per-message).

    Exit 0 nếu không lỗi xử lý bản ghi; 1 nếu consumer DB lỗi hoặc có message lỗi (errors > 0).
    """
    global _shutdown
    _shutdown = False

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    poll_to = _int_env("CONSUMER_POLL_TIMEOUT_MS", 3000)
    kfk = _kafka_consumer_kwargs()
    logger.info(
        "worker=%s start COMMIT_EVERY=%s per_message_db_tx=%s deadlock_retries=%s poll_ms=%s kafka_fetch=%s BOOTSTRAP=%s TOPIC=%s GROUP=%s",
        worker_id,
        COMMIT_EVERY,
        PER_MESSAGE_DB_TX,
        DEADLOCK_RETRIES,
        poll_to,
        kfk,
        BOOTSTRAP,
        TOPIC,
        GROUP,
    )

    consumer = None
    conn = None
    processed = 0
    errors = 0

    try:
        try:
            consumer = KafkaConsumer(
                TOPIC,
                bootstrap_servers=BOOTSTRAP.split(","),
                group_id=GROUP,
                # v1 behavior (kept for reference): Kafka auto-committed offsets.
                # enable_auto_commit=True,
                enable_auto_commit=False,
                auto_offset_reset="earliest",
                value_deserializer=lambda b: json.loads(b.decode("utf-8")),
                consumer_timeout_ms=1000,
                **kfk,
            )
        except KafkaError as e:
            logger.error("worker=%s Kafka consumer failed: %s", worker_id, e)
            return 1

        conn = psycopg2.connect(PG_DSN)
        conn.autocommit = False
        _warm_dimension_caches(conn)
        pending = 0

        while not _shutdown:
            batch = consumer.poll(timeout_ms=poll_to)
            if not batch:
                continue
            for _tp, records in batch.items():
                for rec in records:
                    if _shutdown:
                        break
                    try:
                        row = rec.value
                        if not isinstance(row, dict):
                            raise ValueError("payload must be a JSON object")
                        _upsert_with_retry(conn, row)
                        if PER_MESSAGE_DB_TX:
                            conn.commit()
                        pending += 1

                        if pending >= COMMIT_EVERY:
                            if not PER_MESSAGE_DB_TX:
                                conn.commit()
                            consumer.commit()
                            pending = 0

                        processed += 1
                        if processed % 1000 == 0:
                            logger.info("worker=%s committed %s events", worker_id, processed)
                    except Exception as e:
                        conn.rollback()
                        pending = 0
                        errors += 1
                        logger.error(
                            "worker=%s skip bad message offset=%s: %s payload=%s",
                            worker_id,
                            rec.offset,
                            e,
                            rec.value,
                        )
        if pending > 0:
            conn.commit()
            consumer.commit()
    finally:
        if consumer is not None:
            consumer.close()
        if conn is not None:
            conn.close()
        logger.info("worker=%s stopped processed=%s errors=%s", worker_id, processed, errors)

    return 0 if errors == 0 else 1


def _child_entry(worker_id: int) -> None:
    """Multiprocessing entry: run ``run_consumer`` and exit with its return code."""
    sys.exit(run_consumer(worker_id))


def main() -> int:
    """Start one consumer process or ``WORKERS`` spawn children; propagate non-zero exit if any fail."""
    n = max(1, WORKERS)
    if n == 1:
        return run_consumer(0)

    ctx = multiprocessing.get_context("spawn")
    procs: list[multiprocessing.Process] = []

    def _stop_children(*_args: object) -> None:
        logger.info("Stopping %s worker process(es)...", len(procs))
        for p in procs:
            if p.is_alive():
                p.terminate()
        for p in procs:
            p.join(timeout=30)

    signal.signal(signal.SIGINT, _stop_children)
    signal.signal(signal.SIGTERM, _stop_children)

    for i in range(n):
        p = ctx.Process(target=_child_entry, args=(i,), name=f"consumer-{i}")
        p.start()
        procs.append(p)

    codes = []
    for p in procs:
        p.join()
        codes.append(p.exitcode if p.exitcode is not None else 1)

    return 0 if all(c == 0 for c in codes) else 1


if __name__ == "__main__":
    sys.exit(main())
