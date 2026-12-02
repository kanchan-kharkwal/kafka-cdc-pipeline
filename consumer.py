"""Idempotent CDC consumer: Kafka -> analytics Postgres.
- manual offset commit AFTER the DB commit  => at-least-once
- upsert guarded by source LSN              => replays/out-of-order are harmless
- deletes handled as soft-deletes via op='d'
- malformed messages routed to a DLQ topic
"""
import json, os, signal
import psycopg2
from confluent_kafka import Consumer, Producer

BOOTSTRAP = os.getenv("BOOTSTRAP", "localhost:9092")
TOPICS = ["cdc.public.visits", "cdc.public.payments"]
DLQ = "cdc.dlq"

REQUIRED = {
    "visits": {"visit_id", "clinic_id", "patient_name", "status", "updated_at"},
    "payments": {"payment_id", "visit_id", "amount", "status", "created_at"},
}

SQL = {
"visits": """
INSERT INTO visits_current
  (visit_id, clinic_id, patient_name, status, updated_at, is_deleted, source_lsn, source_ts_ms)
VALUES (%(visit_id)s, %(clinic_id)s, %(patient_name)s, %(status)s, %(updated_at)s,
        %(is_deleted)s, %(lsn)s, %(ts)s)
ON CONFLICT (visit_id) DO UPDATE SET
  clinic_id=EXCLUDED.clinic_id, patient_name=EXCLUDED.patient_name, status=EXCLUDED.status,
  updated_at=EXCLUDED.updated_at, is_deleted=EXCLUDED.is_deleted,
  source_lsn=EXCLUDED.source_lsn, source_ts_ms=EXCLUDED.source_ts_ms, ingested_at=now()
WHERE visits_current.source_lsn < EXCLUDED.source_lsn""",
"payments": """
INSERT INTO payments_current
  (payment_id, visit_id, amount, status, created_at, is_deleted, source_lsn, source_ts_ms)
VALUES (%(payment_id)s, %(visit_id)s, %(amount)s, %(status)s, %(created_at)s,
        %(is_deleted)s, %(lsn)s, %(ts)s)
ON CONFLICT (payment_id) DO UPDATE SET
  visit_id=EXCLUDED.visit_id, amount=EXCLUDED.amount, status=EXCLUDED.status,
  created_at=EXCLUDED.created_at, is_deleted=EXCLUDED.is_deleted,
  source_lsn=EXCLUDED.source_lsn, source_ts_ms=EXCLUDED.source_ts_ms, ingested_at=now()
WHERE payments_current.source_lsn < EXCLUDED.source_lsn""",
}

def parse(raw):
    """Return (table, params). Raises on anything malformed -> goes to DLQ."""
    event = json.loads(raw)
    op = event["op"]
    if op not in ("c", "u", "d", "r"):
        raise ValueError(f"unsupported op {op}")
    table = event["source"]["table"]
    if table not in SQL:
        raise ValueError(f"unknown table {table}")
    row = event["before"] if op == "d" else event["after"]
    if not row:
        raise ValueError("missing row image")
    missing = REQUIRED[table] - row.keys()
    if missing:
        raise ValueError(f"missing columns {missing}")
    params = dict(row)
    params.update(is_deleted=(op == "d"),
                  lsn=event["source"].get("lsn") or 0,
                  ts=event["source"]["ts_ms"])
    return table, params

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
db = psycopg2.connect(host=os.getenv("PGHOST", "localhost"), dbname="analytics",
                      user="postgres", password="postgres")
consumer.subscribe(TOPICS)
print("Consumer started. Ctrl+C to stop.")
total = dlq_count = 0

while running:
    msgs = consumer.consume(num_messages=200, timeout=1.0)
    if not msgs:
        continue
    with db:                       # one DB transaction per batch
        with db.cursor() as cur:
            for m in msgs:
                if m.error():
                    print("Kafka error:", m.error())
                    continue
                if m.value() is None:      # tombstone
                    continue
                try:
                    table, params = parse(m.value())
                except Exception as e:
                    producer.produce(DLQ, key=m.key(), value=m.value(),
                                     headers={"error": str(e)[:200],
                                              "source_topic": m.topic()})
                    dlq_count += 1
                    continue
                cur.execute(SQL[table], params)
                total += 1
    producer.flush()
    consumer.commit(asynchronous=False)    # commit offsets only after DB commit
    print(f"applied={total} dlq={dlq_count}")

consumer.close()
db.close()
