CREATE DATABASE IF NOT EXISTS analytics;

CREATE TABLE IF NOT EXISTS analytics.visits_events (
    visit_id       Int32,
    clinic_id      Nullable(Int32),
    patient_name   Nullable(String),
    status         Nullable(String),
    updated_at     Nullable(DateTime64(6, 'UTC')),
    is_deleted     UInt8,
    source_lsn     UInt64,
    source_ts_ms   UInt64,
    kafka_partition UInt32,
    kafka_offset   UInt64,
    ingested_at    DateTime64(3, 'UTC')
)
ENGINE = MergeTree
ORDER BY (visit_id, source_lsn, kafka_partition, kafka_offset);

CREATE TABLE IF NOT EXISTS analytics.payments_events (
    payment_id     Int32,
    visit_id       Nullable(Int32),
    amount         Nullable(Decimal(10, 2)),
    status         Nullable(String),
    created_at     Nullable(DateTime64(6, 'UTC')),
    is_deleted     UInt8,
    source_lsn     UInt64,
    source_ts_ms   UInt64,
    kafka_partition UInt32,
    kafka_offset   UInt64,
    ingested_at    DateTime64(3, 'UTC')
)
ENGINE = MergeTree
ORDER BY (payment_id, source_lsn, kafka_partition, kafka_offset);

CREATE VIEW IF NOT EXISTS analytics.visits_current AS
SELECT
    visit_id,
    tupleElement(current, 1) AS clinic_id,
    tupleElement(current, 2) AS patient_name,
    tupleElement(current, 3) AS status,
    tupleElement(current, 4) AS updated_at,
    tupleElement(current, 5) AS is_deleted,
    tupleElement(current, 6) AS source_ts_ms,
    tupleElement(current, 7) AS ingested_at
FROM (
    SELECT
        visit_id,
        argMax(
            tuple(clinic_id, patient_name, status, updated_at, is_deleted, source_ts_ms, ingested_at),
            tuple(source_lsn, kafka_partition, kafka_offset)
        ) AS current
    FROM analytics.visits_events
    GROUP BY visit_id
);

CREATE VIEW IF NOT EXISTS analytics.payments_current AS
SELECT
    payment_id,
    tupleElement(current, 1) AS visit_id,
    tupleElement(current, 2) AS amount,
    tupleElement(current, 3) AS status,
    tupleElement(current, 4) AS created_at,
    tupleElement(current, 5) AS is_deleted
FROM (
    SELECT
        payment_id,
        argMax(
            tuple(visit_id, amount, status, created_at, is_deleted),
            tuple(source_lsn, kafka_partition, kafka_offset)
        ) AS current
    FROM analytics.payments_events
    GROUP BY payment_id
);

CREATE VIEW IF NOT EXISTS analytics.revenue_per_clinic AS
SELECT
    v.clinic_id,
    countDistinct(v.visit_id) AS visits,
    ifNull(sum(p.amount), 0) AS revenue
FROM analytics.visits_current AS v
LEFT JOIN analytics.payments_current AS p
    ON p.visit_id = v.visit_id AND p.is_deleted = 0
WHERE v.is_deleted = 0
GROUP BY v.clinic_id;
