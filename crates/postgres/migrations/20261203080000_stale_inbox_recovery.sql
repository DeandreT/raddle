CREATE INDEX raddle_jobs_stale_inbox
    ON raddle_jobs(tenant, destination, lease_until, sequence)
    WHERE kind = 'local' AND status = 'active';
