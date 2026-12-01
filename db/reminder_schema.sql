-- NIDH local synthetic-only mock caregiver reminder outbox.
-- No real phone numbers or external messaging services. NEVER run against real data.
CREATE TABLE IF NOT EXISTS caregiver_reminder_outbox (
  event_id TEXT PRIMARY KEY,
  vaccination_record_id TEXT NOT NULL UNIQUE REFERENCES vaccinations(record_id),
  child_id TEXT NOT NULL,
  vaccine_code TEXT NOT NULL,
  next_dose_no INTEGER NOT NULL CHECK (next_dose_no BETWEEN 2 AND 3),
  assumed_due_at TIMESTAMPTZ NOT NULL,
  status TEXT NOT NULL DEFAULT 'PENDING',
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  mock_logged_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS reminder_outbox_status_idx
  ON caregiver_reminder_outbox(status, created_at);

-- This is the MOCK gateway's durable log, not a record of real SMS delivery.
CREATE TABLE IF NOT EXISTS caregiver_mock_sms_log (
  event_id TEXT PRIMARY KEY REFERENCES caregiver_reminder_outbox(event_id),
  mock_destination TEXT NOT NULL,
  message_text TEXT NOT NULL,
  event_type TEXT NOT NULL DEFAULT 'REMINDER_SCHEDULED',
  logged_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
