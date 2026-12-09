ALTER TABLE raddle_mysql_native_queue_items
    ADD COLUMN diagnostic_category VARBINARY(128),
    ADD COLUMN diagnostic_message VARBINARY(2048),
    ADD COLUMN failure_fingerprint BINARY(32),
    ADD INDEX native_failure_group (tenant, destination, work_state, failure_fingerprint, envelope_id);
