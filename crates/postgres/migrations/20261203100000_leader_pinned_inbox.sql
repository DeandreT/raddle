-- Extend the installed constraint without reclassifying any prior custody kind.
DO $$
DECLARE
    previous_check text;
BEGIN
    SELECT pg_get_expr(conbin, conrelid) INTO STRICT previous_check
    FROM pg_constraint
    WHERE conrelid = 'raddle_jobs'::regclass AND conname = 'raddle_jobs_kind_check';

    EXECUTE format(
        'ALTER TABLE raddle_jobs DROP CONSTRAINT raddle_jobs_kind_check,
         ADD CONSTRAINT raddle_jobs_kind_check CHECK ((%s) OR kind = %L)',
        previous_check, 'leader-pinned-inbox'
    );
END
$$;

CREATE TABLE raddle_leader_inboxes (
    tenant text NOT NULL,
    destination text NOT NULL,
    namespace text NOT NULL REFERENCES raddle_cluster_namespaces(namespace),
    PRIMARY KEY (tenant, destination)
);

CREATE INDEX raddle_jobs_leader_pinned_inbox
    ON raddle_jobs (tenant, destination, sequence)
    WHERE kind = 'leader-pinned-inbox' AND status = 'ready';
