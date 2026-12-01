-- Prototype only. All records and actors are synthetic; do not log API keys.
CREATE TABLE IF NOT EXISTS read_access_audit (
    audit_id TEXT PRIMARY KEY,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    actor_role TEXT NOT NULL,
    requested_path TEXT NOT NULL,
    effective_district TEXT,
    allowed BOOLEAN NOT NULL,
    status_code INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_read_access_audit_time ON read_access_audit (recorded_at DESC);
