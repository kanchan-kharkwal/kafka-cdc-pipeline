# Real-Time CDC Analytics Pipeline

## Objective

This project demonstrates how to make operational data available for analytics without running analytical queries against the transactional database. Clinic visits and payments are written to PostgreSQL, captured as they change, and delivered to ClickHouse for analysis.

The pipeline keeps the operational and analytical workloads separate while making inserts, updates, and deletes visible to the analytics store within seconds. It also retains the incoming change history and provides a reconciliation step to compare the ClickHouse result with its PostgreSQL source.

## Architecture

```text
Clinic application / traffic generator
                 |
                 v
       PostgreSQL (OLTP source)
                 |
           transaction log
                 |
                 v
      Debezium PostgreSQL connector
                 |
                 v
       Kafka CDC topics + DLQ
                 |
                 v
       CDC sink consumer
                 |
                 v
       ClickHouse (OLAP store)
```

### Change capture and transport

PostgreSQL is the source of truth for clinic transactions. Logical replication exposes committed database changes to Debezium, which converts them into CDC events. The connector takes an initial snapshot and then streams ongoing inserts, updates, and deletes from the transaction log.

Debezium publishes visit and payment events to separate Kafka topics. Each event is keyed by its source record's primary key so changes for the same record stay ordered in a Kafka partition. Kafka separates capture from processing: the source can continue producing events while the analytics consumer processes them independently.

### ClickHouse ingestion and current state

The sink consumer reads events from Kafka and appends them to ClickHouse event tables. These tables retain the CDC history for analytical queries. ClickHouse current-state views select the newest version of each record using the PostgreSQL source LSN, with Kafka partition and offset as tie-breakers.

This append-first design fits ClickHouse's OLAP workload: writes are batched, history is retained, and analytical queries operate on columnar data. A revenue-by-clinic view joins the current visits and payments while excluding deleted records.

### Delivery and recovery

The consumer commits Kafka offsets only after the corresponding ClickHouse inserts succeed. A failure before the commit causes Kafka to deliver those events again. The current-state views resolve replays and stale events using source ordering metadata, so repeated delivery does not create multiple current records.

Deletes are recorded as soft deletes in ClickHouse rather than physically removing the event history. Events that cannot be parsed are sent to a dead-letter topic (`cdc.dlq`) so they can be inspected without blocking valid records.

## Services

| Service | Role | Local endpoint |
| --- | --- | --- |
| PostgreSQL | Transactional source and CDC publication | `localhost:5432` |
| Kafka | CDC event transport | `localhost:9092` |
| Kafka Connect / Debezium | PostgreSQL change capture | `localhost:8083` |
| Kafka UI | Topic and connector inspection | `localhost:8080` |
| ClickHouse | Analytical sink | HTTP `localhost:8123`, native `localhost:9000` |

PostgreSQL is the OLTP source. ClickHouse as the OLAP sink.

## Local setup

Requirements: Docker with Docker Compose, Python, and pip.

Copy `.env.example` to `.env` and set a private `CLICKHOUSE_PASSWORD` before starting the services. The local `.env` is excluded from source control. Docker Compose and the Python clients use the same ClickHouse connection settings.

Start the containers and install the Python dependencies:

```powershell
docker compose up -d
python -m pip install -r requirements.txt
```

The `analytics` database, event tables, and views are initialized when ClickHouse starts with an empty data volume. PostgreSQL's clinic tables are initialized the same way. ClickHouse data persists in the `clickhouse_data` Docker volume.

Register the Debezium connector:

```powershell
curl.exe -X POST -H "Content-Type: application/json" --data-binary "@connector/clinic-connector.json" http://localhost:8083/connectors
```

Start the CDC consumer first, then start the traffic generator. Run the live analytics view in another terminal:

```powershell
python consumer.py
python simulator.py 5
python metrics.py
```

The traffic generator's numeric argument controls the approximate number of actions per second. The live view displays visit counts by status, revenue by clinic, and recent ingestion latency.

To reconcile the source and sink, stop the traffic generator, allow the Kafka backlog to drain, and run:

```powershell
python reconcile.py
```

The reconciliation compares active visit and payment counts, payment totals, and completed visit counts between PostgreSQL and ClickHouse.

## Analytical model

- The visit and payment event tables preserve incoming CDC records.
- The current-state views expose one latest row per source primary key.
- The revenue view aggregates non-deleted payments and visits by clinic.
- Source timestamps and ingestion timestamps are retained for latency analysis.

## Configuration

ClickHouse connection settings are read from `.env` or the process environment:

| Variable | Default |
| --- | --- |
| `CLICKHOUSE_HOST` | `localhost` |
| `CLICKHOUSE_PORT` | `8123` |
| `CLICKHOUSE_USER` | `analytics` |
| `CLICKHOUSE_PASSWORD` | Set in `.env` |
| `CLICKHOUSE_DATABASE` | `analytics` |

The supplied Compose stack is intended for local development and demonstration, not as a highly available production deployment.
