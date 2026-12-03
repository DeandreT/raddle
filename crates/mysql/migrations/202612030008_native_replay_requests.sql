ALTER TABLE raddle_mysql_native_queue_items
    ADD COLUMN replay_requested_at DATETIME(6),
    ADD COLUMN replay_requested_by VARBINARY(128),
    ADD COLUMN replay_requested_reason VARBINARY(512),
    ADD INDEX native_replay_pending (tenant, destination, work_state, replay_requested_at, envelope_id);
