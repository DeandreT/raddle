-- An enrollment owns one immutable ordered plan, shared by its input and
-- receiving aliases. Unenrolled queues retain the original direct mode.
ALTER TABLE raddle_grouping_endpoints
    DROP CONSTRAINT raddle_grouping_endpoints_mode_check,
    ADD COLUMN handler_plan jsonb,
    ADD CONSTRAINT raddle_grouping_endpoints_mode_check CHECK (
        (mode IN ('direct','policy','batch') AND handler_plan IS NULL)
        OR (mode='ordered' AND handler_plan IS NOT NULL));
ALTER TABLE raddle_jobs
    ADD COLUMN ordered_sequence bigint,
    ADD COLUMN ordered_position smallint,
    ADD COLUMN ordered_handler text,
    ADD COLUMN ordered_copies uuid[],
    ADD CONSTRAINT raddle_ordered_shape CHECK (
        (ordered_sequence IS NULL AND ordered_position IS NULL AND ordered_handler IS NULL AND ordered_copies IS NULL)
        OR (ordered_sequence IS NOT NULL AND ordered_position IS NOT NULL
            AND grouping_group IS NOT NULL AND grouping_slot IS NOT NULL AND
            ((ordered_position=0 AND ordered_sequence=sequence AND ordered_handler IS NULL
              AND ordered_copies IS NOT NULL AND cardinality(ordered_copies) BETWEEN 1 AND 16)
             OR (ordered_position BETWEEN 1 AND 16 AND ordered_handler IS NOT NULL AND ordered_copies IS NULL))));
CREATE UNIQUE INDEX raddle_ordered_member ON raddle_jobs (ordered_sequence,ordered_position)
    WHERE ordered_sequence IS NOT NULL;
CREATE INDEX raddle_ordered_pending ON raddle_jobs
    (tenant,grouping_domain,grouping_slot,ordered_sequence,ordered_position)
    WHERE ordered_sequence IS NOT NULL AND status IN ('ready','active');
CREATE INDEX raddle_ordered_original ON raddle_jobs (destination,sequence)
    WHERE ordered_position=0 AND status='ready';
