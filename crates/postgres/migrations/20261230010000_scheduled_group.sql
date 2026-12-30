-- Only new explicit bookings supply this metadata. Never infer it from routing.
ALTER TABLE raddle_jobs ADD COLUMN scheduled_group text;

CREATE INDEX raddle_jobs_scheduled_group
    ON raddle_jobs (tenant, scheduled_group, available_at, sequence)
    WHERE scheduled_group IS NOT NULL AND status = 'ready' AND generation = 0;
