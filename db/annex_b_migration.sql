-- Additive changes only. Existing vaccinations and IDs are preserved.
ALTER TABLE vaccinations ADD COLUMN IF NOT EXISTS batch_no TEXT;
ALTER TABLE vaccinations ADD COLUMN IF NOT EXISTS device_id TEXT;
ALTER TABLE vaccinations ADD COLUMN IF NOT EXISTS device_ts TIMESTAMPTZ;
ALTER TABLE vaccinations ADD COLUMN IF NOT EXISTS payload_bytes INTEGER;
