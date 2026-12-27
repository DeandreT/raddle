ALTER TABLE raddle_jobs
    DROP CONSTRAINT raddle_jobs_kind_check,
    ADD CONSTRAINT raddle_jobs_kind_check CHECK (kind IN ('local', 'remote', 'exclusive-inbox'));

CREATE INDEX raddle_jobs_exclusive_inbox
    ON raddle_jobs (tenant, destination, sequence)
    WHERE kind = 'exclusive-inbox' AND status = 'ready';
