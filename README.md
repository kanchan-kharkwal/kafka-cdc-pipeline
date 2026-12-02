# Real-Time CDC Pipeline: Postgres -> Debezium -> Kafka -> Idempotent Consumer -> Analytics DB

## Problem
Analytics on the production OLTP DB slows the app, and batch jobs leave data stale.
## Solution
Stream every insert/update/delete via CDC into Kafka and apply it idempotently to an analytics store.

## Architecture
simulator.py -> Postgres(clinic) -> Debezium -> Kafka (cdc.public.visits / payments) -> consumer.py -> Postgres(analytics)
Bad messages -> cdc.dlq

## Run
1. pip install -r requirements.txt
2. docker compose up -d
3. curl -X POST -H "Content-Type: application/json" --data @connector/clinic-connector.json http://localhost:8083/connectors
4. python consumer.py
5. python simulator.py 5
6. python metrics.py
7. python reconcile.py

## Design decisions
- Key = primary key (visit_id) so all changes to one row land in one partition (ordering preserved)
- At-least-once: offsets committed only after DB commit
- Idempotency: upsert guarded by `source_lsn < EXCLUDED.source_lsn`; replays and stale events are ignored
- Deletes via op='d' -> soft delete
- REPLICA IDENTITY FULL so before-images exist
- DLQ for malformed events
- JSON for speed; production would use Avro + Schema Registry

## Failure tests
(fill in your measured results here)
