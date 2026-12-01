-- Additive sensor stream schema. Does not modify existing vaccination tables or data.
-- LOCAL SYNTHETIC DATA ONLY; alerts are database log entries, not real messages.
CREATE TABLE IF NOT EXISTS sensor_batch_ledger (
    batch_key TEXT PRIMARY KEY,
    content_sha TEXT NOT NULL,
    expected_records INT NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    queued_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS sensor_readings (
    reading_id TEXT PRIMARY KEY,
    sensor_id TEXT NOT NULL,
    facility_id TEXT NOT NULL,
    reading_ts TIMESTAMPTZ NOT NULL,
    temp_c DOUBLE PRECISION NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE(sensor_id, reading_ts)
);

CREATE TABLE IF NOT EXISTS sensor_batch_outcomes (
    batch_key TEXT NOT NULL,
    reading_id TEXT NOT NULL,
    outcome TEXT NOT NULL,
    reason TEXT,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY(batch_key, reading_id)
);

CREATE TABLE IF NOT EXISTS sensor_rejections (
    batch_key TEXT NOT NULL,
    reading_id TEXT NOT NULL,
    reason TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    rejected_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY(batch_key, reading_id)
);

-- MOCK ONLY: this table stands in for fridge-alert/SMS delivery, without sending messages.
CREATE TABLE IF NOT EXISTS sensor_alerts (
    reading_id TEXT PRIMARY KEY REFERENCES sensor_readings(reading_id),
    sensor_id TEXT NOT NULL,
    facility_id TEXT NOT NULL,
    temp_c DOUBLE PRECISION NOT NULL,
    reason TEXT NOT NULL,
    gateway TEXT NOT NULL DEFAULT 'MOCK-LOG-ONLY',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
