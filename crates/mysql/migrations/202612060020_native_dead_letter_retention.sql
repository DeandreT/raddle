ALTER TABLE raddle_mysql_native_replay_audit
    DROP FOREIGN KEY raddle_mysql_native_replay_audit_ibfk_1,
    ADD INDEX native_replay_retention (tenant, destination, replayed_at, envelope_id, failure_episode),
    ADD CONSTRAINT native_replay_queue
        FOREIGN KEY (tenant, destination) REFERENCES raddle_mysql_native_queues (tenant, destination);

ALTER TABLE raddle_mysql_native_queue_items
    ADD INDEX native_archive_retention (tenant, destination, work_state, archived_at, envelope_id);
