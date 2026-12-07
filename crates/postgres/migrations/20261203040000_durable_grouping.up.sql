CREATE TABLE raddle_grouping_domains (
    name text PRIMARY KEY,
    slot_count smallint NOT NULL CHECK (slot_count BETWEEN 1 AND 256),
    UNIQUE (name, slot_count)
);

CREATE TABLE raddle_grouping_endpoints (
    destination text PRIMARY KEY,
    domain text NOT NULL,
    slot_count smallint NOT NULL,
    mode text NOT NULL CHECK (mode IN ('direct', 'policy', 'batch')),
    UNIQUE (destination, domain, slot_count),
    FOREIGN KEY (domain, slot_count) REFERENCES raddle_grouping_domains (name, slot_count)
);

ALTER TABLE raddle_jobs
    ADD COLUMN grouping_domain text,
    ADD COLUMN grouping_slots smallint,
    ADD COLUMN grouping_slot smallint,
    ADD COLUMN grouping_group bytea,
    ADD CONSTRAINT raddle_job_grouping_binding
        FOREIGN KEY (destination, grouping_domain, grouping_slots)
        REFERENCES raddle_grouping_endpoints (destination, domain, slot_count),
    ADD CONSTRAINT raddle_job_grouping_range CHECK (
        (grouping_domain IS NULL AND grouping_slots IS NULL
            AND grouping_slot IS NULL AND grouping_group IS NULL)
        OR (kind = 'local' AND grouping_domain IS NOT NULL AND grouping_slots IS NOT NULL
            AND (grouping_slot IS NULL OR grouping_slot BETWEEN 0 AND grouping_slots - 1))
    );

CREATE INDEX raddle_jobs_grouped_claim ON raddle_jobs
    (destination, grouping_slot, sequence)
    WHERE grouping_domain IS NOT NULL AND status IN ('ready', 'active');

ALTER TABLE raddle_batches
    ADD COLUMN grouping_domain text,
    ADD COLUMN grouping_slots smallint,
    ADD COLUMN grouping_slot smallint,
    ADD COLUMN grouping_group bytea,
    ADD CONSTRAINT raddle_batch_grouping_binding
        FOREIGN KEY (destination, grouping_domain, grouping_slots)
        REFERENCES raddle_grouping_endpoints (destination, domain, slot_count),
    ADD CONSTRAINT raddle_batch_grouping_range CHECK (
        (grouping_domain IS NULL AND grouping_slots IS NULL
            AND grouping_slot IS NULL AND grouping_group IS NULL)
        OR (grouping_domain IS NOT NULL AND grouping_slots IS NOT NULL
            AND (grouping_slot IS NULL OR grouping_slot BETWEEN 0 AND grouping_slots - 1))
    );

-- Receipt keys describe a final projection path, independent of current rules.
-- Retain the original input and the original job, not a second settlement state.
CREATE TABLE raddle_grouping_receipts (
    source text NOT NULL,
    tenant text NOT NULL,
    root_id uuid NOT NULL,
    destination text NOT NULL,
    path jsonb NOT NULL,
    original bytea NOT NULL,
    route_plan bytea CHECK (octet_length(route_plan) = 32),
    job_id uuid NOT NULL REFERENCES raddle_jobs (id) ON DELETE CASCADE,
    PRIMARY KEY (source, tenant, root_id, destination, path)
);
CREATE INDEX raddle_grouping_receipts_job ON raddle_grouping_receipts (job_id);

CREATE TABLE raddle_batch_commit_guards (
    batch_id uuid PRIMARY KEY REFERENCES raddle_batches (id) ON DELETE CASCADE,
    generation bigint NOT NULL
);

CREATE TABLE raddle_batch_commit_recovery (
    id bigserial PRIMARY KEY,
    batch_id uuid NOT NULL REFERENCES raddle_batches (id),
    generation bigint NOT NULL,
    actor text NOT NULL,
    reason text NOT NULL,
    recovered_at timestamptz NOT NULL
);
