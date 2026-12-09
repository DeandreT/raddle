-- The original unnamed constraint gets different names on MySQL and MariaDB.
SET @raddle_old_audit_fk = (
    SELECT CONSTRAINT_NAME
    FROM information_schema.REFERENTIAL_CONSTRAINTS
    WHERE CONSTRAINT_SCHEMA = DATABASE()
      AND TABLE_NAME = 'raddle_mysql_native_replay_audit'
      AND REFERENCED_TABLE_NAME = 'raddle_mysql_native_queue_items'
);
SET @raddle_audit_alter = CONCAT(
    'ALTER TABLE raddle_mysql_native_replay_audit DROP FOREIGN KEY `',
    REPLACE(@raddle_old_audit_fk, '`', '``'),
    '`, ADD INDEX native_replay_retention (tenant, destination, replayed_at, envelope_id, failure_episode),
        ADD CONSTRAINT native_replay_queue
            FOREIGN KEY (tenant, destination) REFERENCES raddle_mysql_native_queues (tenant, destination)'
);
PREPARE raddle_audit_retention FROM @raddle_audit_alter;
EXECUTE raddle_audit_retention;
DEALLOCATE PREPARE raddle_audit_retention;

ALTER TABLE raddle_mysql_native_queue_items
    ADD INDEX native_archive_retention (tenant, destination, work_state, archived_at, envelope_id);
