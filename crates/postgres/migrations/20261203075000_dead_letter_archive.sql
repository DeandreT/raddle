ALTER TABLE raddle_jobs ADD COLUMN archived_at timestamptz;
ALTER TABLE raddle_jobs ADD CONSTRAINT raddle_jobs_archive_is_dead
    CHECK (archived_at IS NULL OR status = 'dead');

CREATE INDEX raddle_jobs_archive_retention
    ON raddle_jobs(tenant, archived_at, sequence)
    WHERE status = 'dead' AND archived_at IS NOT NULL;

CREATE TABLE raddle_dead_letter_archive_audit (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    job_id uuid NOT NULL REFERENCES raddle_jobs(id) ON DELETE RESTRICT,
    action text NOT NULL CHECK (action IN ('archive', 'restore', 'expire')),
    actor text NOT NULL CHECK (octet_length(actor) BETWEEN 1 AND 128),
    reason text NOT NULL CHECK (octet_length(reason) BETWEEN 1 AND 512),
    acted_at timestamptz NOT NULL
);
