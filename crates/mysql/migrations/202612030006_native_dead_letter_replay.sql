ALTER TABLE raddle_mysql_native_queue_items
    ADD COLUMN failure_episode BIGINT UNSIGNED NOT NULL DEFAULT 0;

UPDATE raddle_mysql_native_queue_items
SET failure_episode=1
WHERE work_state='dead';

CREATE TABLE raddle_mysql_native_replay_audit (
    tenant VARBINARY(128) NOT NULL,
    destination VARBINARY(128) NOT NULL,
    envelope_id BINARY(16) NOT NULL,
    failure_episode BIGINT UNSIGNED NOT NULL,
    failed_at DATETIME(6) NOT NULL,
    replayed_at DATETIME(6) NOT NULL,
    actor VARBINARY(128) NOT NULL,
    reason VARBINARY(512) NOT NULL,
    PRIMARY KEY (tenant, destination, envelope_id, failure_episode),
    FOREIGN KEY (tenant, destination, envelope_id)
        REFERENCES raddle_mysql_native_queue_items (tenant, destination, envelope_id)
) ENGINE=InnoDB;
