ALTER TABLE raddle_mysql_native_queue_items
    ADD COLUMN work_state ENUM('queued','ready','completed','dead') NOT NULL DEFAULT 'queued',
    ADD COLUMN failed_at DATETIME(6),
    ADD COLUMN failure_code VARBINARY(32),
    ADD INDEX native_recipient_ready (tenant, destination, work_state, envelope_id);
