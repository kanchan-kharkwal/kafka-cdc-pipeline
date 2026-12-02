-- ===== SOURCE (OLTP) =====
CREATE TABLE visits (
    visit_id     SERIAL PRIMARY KEY,
    clinic_id    INT NOT NULL,
    patient_name TEXT NOT NULL,
    status       TEXT NOT NULL DEFAULT 'waiting',
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE payments (
    payment_id SERIAL PRIMARY KEY,
    visit_id   INT NOT NULL,
    amount     NUMERIC(10,2) NOT NULL,
    status     TEXT NOT NULL DEFAULT 'paid',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- full row image on UPDATE/DELETE so Debezium 'before' is populated
ALTER TABLE visits   REPLICA IDENTITY FULL;
ALTER TABLE payments REPLICA IDENTITY FULL;

-- ===== SINK (analytics) =====
CREATE DATABASE analytics;
\c analytics

CREATE TABLE visits_current (
    visit_id      INT PRIMARY KEY,
    clinic_id     INT,
    patient_name  TEXT,
    status        TEXT,
    updated_at    TIMESTAMPTZ,
    is_deleted    BOOLEAN DEFAULT FALSE,
    source_lsn    BIGINT DEFAULT 0,
    source_ts_ms  BIGINT,
    ingested_at   TIMESTAMPTZ DEFAULT now()
);
CREATE TABLE payments_current (
    payment_id    INT PRIMARY KEY,
    visit_id      INT,
    amount        DOUBLE PRECISION,
    status        TEXT,
    created_at    TIMESTAMPTZ,
    is_deleted    BOOLEAN DEFAULT FALSE,
    source_lsn    BIGINT DEFAULT 0,
    source_ts_ms  BIGINT,
    ingested_at   TIMESTAMPTZ DEFAULT now()
);

CREATE VIEW revenue_per_clinic AS
SELECT v.clinic_id,
       COUNT(DISTINCT v.visit_id) AS visits,
       COALESCE(SUM(p.amount), 0) AS revenue
FROM visits_current v
LEFT JOIN payments_current p
       ON p.visit_id = v.visit_id AND NOT p.is_deleted
WHERE NOT v.is_deleted
GROUP BY v.clinic_id;
