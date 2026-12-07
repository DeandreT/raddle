ALTER TABLE raddle_mysql_external_inbox
    ADD COLUMN work_state ENUM('ready','completed','dead') NOT NULL DEFAULT 'ready',
    ADD COLUMN failure_episode BIGINT UNSIGNED NOT NULL DEFAULT 0,
    ADD COLUMN failed_at DATETIME(6),
    ADD COLUMN failure_code VARBINARY(32),
    ADD INDEX raddle_mysql_external_ready (source_id, work_state, input_id);

CREATE TABLE raddle_mysql_inbox_replay_audit (
    source_id BIGINT UNSIGNED NOT NULL,
    input_id BINARY(16) NOT NULL,
    failure_episode BIGINT UNSIGNED NOT NULL,
    replayed_at DATETIME(6) NOT NULL,
    actor VARBINARY(128) NOT NULL,
    reason VARBINARY(512) NOT NULL,
    PRIMARY KEY (source_id, input_id, failure_episode),
    FOREIGN KEY (source_id, input_id)
        REFERENCES raddle_mysql_external_inbox (source_id, input_id)
) ENGINE=InnoDB;
