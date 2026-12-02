"""Idempotent CDC consumer: Kafka -> ClickHouse analytics.
- manual offset commit AFTER ClickHouse inserts => at-least-once
- latest state is selected by source LSN and Kafka position
- deletes handled as soft-deletes via op='d'
- malformed messages routed to a DLQ topic
"""
import json
import os
import signal
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import clickhouse_connect
from confluent_kafka import Consumer, Producer
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().with_name(".env"))

BOOTSTRAP = os.getenv("BOOTSTRAP", "localhost:9092")
TOPICS = ["cdc.public.visits", "cdc.public.payments"]
DLQ = "cdc.dlq"

REQUIRED = {
    "visits": {"visit_id", "clinic_id", "patient_name", "status", "updated_at"},
    "payments": {"payment_id", "visit_id", "amount", "status", "created_at"},
}
COLUMNS = {
    "visits_events": [
        "visit_id", "clinic_id", "patient_name", "status", "updated_at",
        "is_deleted", "source_lsn", "source_ts_ms", "kafka_partition",
        "kafka_offset", "ingested_at",
    ],
    "payments_events": [
        "payment_id", "visit_id", "amount", "status", "created_at",
        "is_deleted", "source_lsn", "source_ts_ms", "kafka_partition",
        "kafka_offset", "ingested_at",
    ],
}


def parse_datetime(value):
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(value / 1000, tz=timezone.utc)
    if isinstance(value, str):
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    return value


def parse(raw, partition, offset):
    """Return (table, row). Raises on malformed events so they go to the DLQ."""
    event = json.loads(raw)
    op = event["op"]
    if op not in ("c", "u", "d", "r"):
        raise ValueError(f"unsupported op {op}")

    table = event["source"]["table"]
    if table not in REQUIRED:
        raise ValueError(f"unknown table {table}")

    row = event["before"] if op == "d" else event["after"]
    if not row:
        raise ValueError("missing row image")

    missing = REQUIRED[table] - row.keys()
    if missing:
        raise ValueError(f"missing columns {missing}")

    source = event["source"]
    common = [
        op == "d",
        int(source.get("lsn") or 0),
        int(source["ts_ms"]),
        partition,
        offset,
        datetime.now(timezone.utc),
    ]
    if table == "visits":
        target = "visits_events"
        data = [
            int(row["visit_id"]),
            int(row["clinic_id"]),
            row["patient_name"],
            row["status"],
            parse_datetime(row["updated_at"]),
        ]
    else:
        target = "payments_events"
        data = [
            int(row["payment_id"]),
            int(row["visit_id"]),
            Decimal(str(row["amount"])),
            row["status"],
            parse_datetime(row["created_at"]),
        ]
    return target, data + common


running = True


def stop(*_):
    global running
    running = False


signal.signal(signal.SIGINT, stop)
signal.signal(signal.SIGTERM, stop)

consumer = Consumer({
    "bootstrap.servers": BOOTSTRAP,
    "group.id": "analytics-sink",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})
producer = Producer({"bootstrap.servers": BOOTSTRAP})
clickhouse_password = os.getenv("CLICKHOUSE_PASSWORD")
if not clickhouse_password:
    raise RuntimeError("Set CLICKHOUSE_PASSWORD in .env or the environment")
client = clickhouse_connect.get_client(
    host=os.getenv("CLICKHOUSE_HOST", "localhost"),
    port=int(os.getenv("CLICKHOUSE_PORT", "8123")),
    username=os.getenv("CLICKHOUSE_USER", "analytics"),
    password=clickhouse_password,
    database=os.getenv("CLICKHOUSE_DATABASE", "analytics"),
)
consumer.subscribe(TOPICS)
print("Consumer started. Ctrl+C to stop.")
total = dlq_count = 0

while running:
    msgs = consumer.consume(num_messages=200, timeout=1.0)
    if not msgs:
        continue

    batches = {"visits_events": [], "payments_events": []}
    for msg in msgs:
        if msg.error():
            print("Kafka error:", msg.error())
            continue
        if msg.value() is None:
            continue
        try:
            table, row = parse(msg.value(), msg.partition(), msg.offset())
        except Exception as error:
            producer.produce(
                DLQ,
                key=msg.key(),
                value=msg.value(),
                headers={
                    "error": str(error)[:200],
                    "source_topic": msg.topic(),
                },
            )
            dlq_count += 1
            continue
        batches[table].append(row)

    for table, rows in batches.items():
        if rows:
            client.insert(table, rows, column_names=COLUMNS[table])
            total += len(rows)

    producer.flush()
    consumer.commit(asynchronous=False)
    print(f"applied={total} dlq={dlq_count}")

consumer.close()
client.close()
