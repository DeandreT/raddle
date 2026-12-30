-- Existing episodes retain their original terminal classifier and no diagnostic.
ALTER TABLE raddle_dead_letter_history
    ADD COLUMN diagnostic_category text,
    ADD COLUMN diagnostic_site text,
    ADD COLUMN diagnostic_message text,
    ADD COLUMN failure_fingerprint bytea,
    ADD CONSTRAINT raddle_failure_diagnostic_shape CHECK (
        (diagnostic_category IS NULL AND diagnostic_site IS NULL
         AND diagnostic_message IS NULL AND failure_fingerprint IS NULL)
        OR (diagnostic_category IS NOT NULL AND octet_length(diagnostic_category) BETWEEN 1 AND 128
            AND diagnostic_site IS NOT NULL AND octet_length(diagnostic_site) BETWEEN 1 AND 128
            AND failure_fingerprint IS NOT NULL AND octet_length(failure_fingerprint) = 32
            AND (diagnostic_message IS NULL OR octet_length(diagnostic_message) BETWEEN 1 AND 512))
    ) NOT VALID;
