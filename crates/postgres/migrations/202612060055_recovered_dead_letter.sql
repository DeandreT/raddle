ALTER TABLE raddle_jobs ADD COLUMN recovery_diagnostics bytea
    CHECK (octet_length(recovery_diagnostics) <= 409600);
