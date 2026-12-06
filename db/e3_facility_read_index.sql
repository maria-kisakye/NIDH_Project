-- E3 read-path optimisation. Non-destructive, idempotent YSQL index.
-- Run only while the E3 load generator is stopped. Keep original experiment evidence.
CREATE INDEX IF NOT EXISTS idx_nidh_vaccinations_facility_recorded_at
    ON vaccinations (facility_id, recorded_at);

-- This is a read-only consistency check of the pre-aggregate used by /dashboard.
SELECT
    (SELECT COUNT(*) FROM vaccinations) AS actual_vaccinations,
    (SELECT COALESCE(SUM(total_records),0) FROM district_coverage) AS district_aggregate;
