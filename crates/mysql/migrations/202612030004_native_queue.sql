CREATE TABLE raddle_mysql_native_queues (
    tenant VARBINARY(128) NOT NULL,
    destination VARBINARY(128) NOT NULL,
    PRIMARY KEY (tenant, destination)
) ENGINE=InnoDB;

CREATE TABLE raddle_mysql_native_queue_items (
    tenant VARBINARY(128) NOT NULL,
    destination VARBINARY(128) NOT NULL,
    envelope_id BINARY(16) NOT NULL,
    envelope LONGBLOB NOT NULL,
    PRIMARY KEY (tenant, destination, envelope_id),
    FOREIGN KEY (tenant, destination) REFERENCES raddle_mysql_native_queues (tenant, destination)
) ENGINE=InnoDB;

ALTER TABLE raddle_mysql_outbox
    ADD COLUMN delivery ENUM('remote', 'native') NOT NULL DEFAULT 'remote',
    DROP INDEX tenant,
    DROP INDEX tenant_2,
    ADD UNIQUE INDEX outbox_identity (tenant, destination, delivery, envelope_id),
    ADD INDEX outbox_ready (tenant, destination, delivery, ready_at, sequence_id);
