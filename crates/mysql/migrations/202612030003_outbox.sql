CREATE TABLE raddle_mysql_outbox (
    sequence_id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    tenant VARBINARY(128) NOT NULL,
    destination VARBINARY(128) NOT NULL,
    envelope_id BINARY(16) NOT NULL,
    envelope LONGBLOB NOT NULL,
    ready_at DATETIME(6) NOT NULL DEFAULT (UTC_TIMESTAMP(6)),
    UNIQUE (tenant, destination, envelope_id),
    INDEX (tenant, destination, ready_at, sequence_id)
) ENGINE=InnoDB;
