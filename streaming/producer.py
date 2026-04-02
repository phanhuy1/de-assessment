#!/usr/bin/env python3
"""
Publish each row of de_assessment_data.csv to Kafka topic 'events' as JSON.
Standalone script (not Airflow).

Tuning via env: PRODUCER_BATCH_SIZE, PRODUCER_LINGER_MS, PRODUCER_COMPRESSION_TYPE
(gzip/snappy/lz4/none), PRODUCER_ACKS, PRODUCER_ENABLE_IDEMPOTENCE (forces acks=all),
PRODUCER_BUFFER_MEMORY. Larger fetch batches + linger improve throughput; compression
reduces bytes on the wire (gzip needs no extra pip package; lz4/snappy if installed).
"""

from __future__ import annotations

import csv
import json
import logging
import os
import sys
import time
from pathlib import Path

from kafka import KafkaProducer
from kafka.errors import KafkaError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger(__name__)

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "events")
DELAY_SEC = float(os.environ.get("PRODUCER_DELAY_SEC", "0.001"))
FLUSH_EVERY = int(os.environ.get("PRODUCER_FLUSH_EVERY", "1"))
SYNC_PER_MESSAGE = os.environ.get("PRODUCER_SYNC_PER_MESSAGE", "false").lower() == "true"
CSV_PATH = Path(
    os.environ.get("CSV_PATH", str(Path(__file__).resolve().parent.parent / "de_assessment_data.csv"))
)


def _int_env(name: str, default: int) -> int:
    """Return integer from ``os.environ[name]``, or ``default`` if unset/blank."""
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    return int(raw)


def _parse_acks(raw: str) -> int | str:
    """kafka-python encodes ProduceRequest with int acks (0, 1) or all → -1; str '1' breaks the wire format."""
    s = raw.strip().lower()
    if s in ("all", "-1"):
        return "all"
    return int(s)


def _producer_kwargs() -> dict:
    """Build ``KafkaProducer`` keyword args from env (batch, linger, acks, compression, idempotence)."""
    batch_size = _int_env("PRODUCER_BATCH_SIZE", 262144)
    linger_ms = _int_env("PRODUCER_LINGER_MS", 5)
    buffer_mem = _int_env("PRODUCER_BUFFER_MEMORY", 33554432)
    raw_comp = os.environ.get("PRODUCER_COMPRESSION_TYPE", "gzip").strip().lower()
    compression_type = None if raw_comp in ("none", "", "off") else raw_comp
    idem = os.environ.get("PRODUCER_ENABLE_IDEMPOTENCE", "false").lower() == "true"
    acks: int | str = _parse_acks(os.environ.get("PRODUCER_ACKS", "1"))
    if idem:
        acks = "all"
    kw: dict = {
        "batch_size": batch_size,
        "linger_ms": linger_ms,
        "buffer_memory": buffer_mem,
        "compression_type": compression_type,
        "acks": acks,
        "retries": float("inf") if idem else 5,
        "enable_idempotence": idem,
    }
    return kw

# Header order must match the CSV file (and staging_raw_events in Postgres).
COLUMNS = [
    "event_id",
    "event_timestamp",
    "entity_id",
    "zone_id",
    "destination_id",
    "vendor_id",
    "event_type",
    "rate_type",
    "duration",
    "passenger_count",
    "value",
    "sub_value",
    "total_value",
    "payment_method",
]


def main() -> int:
    """Read CSV rows, publish JSON to Kafka. Exit 0 on success, 1 on error, 130 on Ctrl+C."""
    if not CSV_PATH.is_file():
        logger.error("CSV not found: %s", CSV_PATH)
        return 1

    pk = _producer_kwargs()
    logger.info("Producer kafka config: %s", pk)
    try:
        producer = KafkaProducer(
            bootstrap_servers=BOOTSTRAP.split(","),
            value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k is not None else None,
            **pk,
        )
    except KafkaError as e:
        logger.error("Could not create producer: %s", e)
        return 1

    sent = 0
    pending = []
    try:
        with CSV_PATH.open(newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            missing = set(COLUMNS) - set(reader.fieldnames or [])
            if missing:
                logger.error("CSV missing columns: %s", missing)
                return 1
            for row in reader:
                payload = {k: (row.get(k) or "").strip() for k in COLUMNS}
                key = payload.get("event_id") or None
                future = producer.send(TOPIC, key=key, value=payload)
                # v1 behavior (kept for reference): synchronous ack per message.
                # future.get(timeout=30)
                if SYNC_PER_MESSAGE:
                    future.get(timeout=30)
                else:
                    pending.append(future)
                    if len(pending) >= FLUSH_EVERY:
                        for fmsg in pending:
                            fmsg.get(timeout=30)
                        pending.clear()
                sent += 1
                if DELAY_SEC > 0:
                    time.sleep(DELAY_SEC)
        if pending:
            for fmsg in pending:
                fmsg.get(timeout=30)
        producer.flush()
    except KeyboardInterrupt:
        logger.info("Interrupted after %s messages", sent)
        return 130
    except Exception:
        logger.exception("Producer failed after %s messages", sent)
        return 1
    finally:
        producer.close()

    logger.info("Published %s rows to topic %s", sent, TOPIC)
    return 0


if __name__ == "__main__":
    sys.exit(main())
