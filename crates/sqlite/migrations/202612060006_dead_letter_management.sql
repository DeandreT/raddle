ALTER TABLE raddle_jobs ADD COLUMN failed_at INTEGER;
ALTER TABLE raddle_jobs ADD COLUMN archived_at INTEGER;

CREATE INDEX raddle_dead_letter_page ON raddle_jobs(tenant, archived_at, sequence)
    WHERE status='dead';
