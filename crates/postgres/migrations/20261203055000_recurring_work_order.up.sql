ALTER TABLE raddle_recurring
    ADD COLUMN pending_work_at timestamptz CHECK (isfinite(pending_work_at));

UPDATE raddle_recurring SET pending_work_at = LEAST(next_due, clock_timestamp())
    WHERE preschedule AND NOT cancelled AND paused_at IS NULL
        AND (cardinality(pending_jobs) = 0 OR pending_needs_repair);
