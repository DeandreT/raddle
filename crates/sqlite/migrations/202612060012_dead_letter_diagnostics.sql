ALTER TABLE raddle_jobs ADD COLUMN diagnostic_category TEXT;
ALTER TABLE raddle_jobs ADD COLUMN diagnostic_site TEXT;
ALTER TABLE raddle_jobs ADD COLUMN diagnostic_message TEXT;
ALTER TABLE raddle_jobs ADD COLUMN failure_fingerprint BLOB;

CREATE INDEX raddle_dead_letter_fingerprint ON raddle_jobs(tenant, failure_fingerprint, sequence)
    WHERE status='dead';
