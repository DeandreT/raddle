-- Admission provenance, independent of worker eligibility and retry timing.
-- Existing deliveries have no explicit booking and are not backfilled.
ALTER TABLE raddle_jobs ADD COLUMN scheduled_contract text
    CHECK (scheduled_contract IS NULL OR kind = 'local');

CREATE INDEX raddle_jobs_scheduled_messages
    ON raddle_jobs (tenant, scheduled_contract, available_at, sequence)
    WHERE scheduled_contract IS NOT NULL AND status = 'ready' AND generation = 0;
