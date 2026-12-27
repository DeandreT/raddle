-- Attempt-local diagnostic context, separate from the immutable admission.
ALTER TABLE raddle_jobs
    ADD COLUMN previous_attempt_activity_id text,
    ADD COLUMN activity_generation bigint,
    ADD CONSTRAINT raddle_attempt_activity CHECK (
        (previous_attempt_activity_id IS NULL AND activity_generation IS NULL)
        OR (kind = 'local' AND previous_attempt_activity_id IS NOT NULL
            AND octet_length(previous_attempt_activity_id) BETWEEN 1 AND 256
            AND activity_generation IS NOT NULL AND activity_generation > 0)
    );
