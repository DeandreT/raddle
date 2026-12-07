ALTER TABLE raddle_jobs ADD COLUMN scheduled_contract TEXT;
ALTER TABLE raddle_jobs ADD COLUMN scheduled_saga TEXT;

CREATE INDEX raddle_scheduled_due
    ON raddle_jobs (tenant, destination, kind, available_at, sequence)
    WHERE scheduled_contract IS NOT NULL AND status = 'ready' AND generation = 0;
