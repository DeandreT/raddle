ALTER TABLE raddle_mysql_native_queue_items
    ADD INDEX native_dead_letter_code (tenant, destination, work_state, failure_code, envelope_id);
