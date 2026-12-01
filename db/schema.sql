-- Only SYNTHETIC identifiers. YSQL tables use distributed hash sharding by default.
-- Run via: Get-Content .\db\schema.sql -Raw | docker compose -f compose.yaml -f compose.yugabyte.yaml exec -T yb1 bin/ysqlsh -h yb1 -U yugabyte -d yugabyte -v ON_ERROR_STOP=1

CREATE TABLE IF NOT EXISTS batch_ledger (
    batch_key TEXT PRIMARY KEY,
    content_sha TEXT NOT NULL,
    expected_records INT NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    queued_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS vaccinations (
    record_id TEXT PRIMARY KEY,
    child_id TEXT NOT NULL,
    facility_id TEXT NOT NULL,
    district TEXT NOT NULL,
    vaccine_code TEXT NOT NULL,
    dose_no INT NOT NULL,
    administered_at TIMESTAMPTZ NOT NULL,
    payload_sha TEXT NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT unique_child_dose UNIQUE (child_id, vaccine_code, dose_no)
);

CREATE TABLE IF NOT EXISTS batch_outcomes (
    batch_key TEXT NOT NULL,
    record_id TEXT NOT NULL,
    outcome TEXT NOT NULL,
    reason TEXT,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (batch_key, record_id)
);

CREATE TABLE IF NOT EXISTS rejected_records (
    batch_key TEXT NOT NULL,
    record_id TEXT NOT NULL,
    reason TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    rejected_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (batch_key, record_id)
);

CREATE TABLE IF NOT EXISTS district_coverage (
    district TEXT PRIMARY KEY,
    total_records BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
