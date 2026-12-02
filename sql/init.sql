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
