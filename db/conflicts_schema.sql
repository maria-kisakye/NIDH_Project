-- Synthetic correction overlay: original vaccination events remain immutable.
-- Order is deterministic: higher logical_clock wins; edit_id breaks ties.
CREATE TABLE IF NOT EXISTS vaccination_edit_current (
  record_id TEXT PRIMARY KEY REFERENCES vaccinations(record_id),
  logical_clock BIGINT NOT NULL CHECK (logical_clock >= 0),
  edit_id TEXT NOT NULL,
  batch_no TEXT NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS vaccination_edit_events (
  edit_id TEXT PRIMARY KEY,
  record_id TEXT NOT NULL REFERENCES vaccinations(record_id),
  logical_clock BIGINT NOT NULL CHECK (logical_clock >= 0),
  requested_batch_no TEXT NOT NULL,
  result TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS vaccination_edit_events_record_idx
  ON vaccination_edit_events(record_id);
