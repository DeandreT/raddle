CREATE TABLE raddle_mysql_external_sources (
    source_id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    tenant VARBINARY(128) NOT NULL,
    source_name VARBINARY(128) NOT NULL,
    source_schema VARBINARY(64) NOT NULL,
    source_table VARBINARY(64) NOT NULL,
    definition BLOB NOT NULL,
    cursor_key VARBINARY(144),
    high_key VARBINARY(144),
    UNIQUE (tenant, source_name),
    UNIQUE (source_schema, source_table)
) ENGINE=InnoDB;

CREATE TABLE raddle_mysql_external_inbox (
    source_id BIGINT UNSIGNED NOT NULL,
    input_id BINARY(16) NOT NULL,
    input_hash BINARY(32) NOT NULL,
    canonical_hash BINARY(32) NOT NULL,
    envelope LONGBLOB NOT NULL,
    PRIMARY KEY (source_id, input_id),
    FOREIGN KEY (source_id) REFERENCES raddle_mysql_external_sources (source_id)
) ENGINE=InnoDB;

CREATE TABLE raddle_mysql_external_quarantine (
    sequence_id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    source_id BIGINT UNSIGNED NOT NULL,
    source_key VARBINARY(144) NOT NULL,
    input_hash BINARY(32) NOT NULL,
    first_seen DATETIME(6) NOT NULL,
    diagnostic_time VARCHAR(32),
    code VARCHAR(32) NOT NULL,
    body LONGBLOB,
    alias_value VARBINARY(4096),
    replayed_at DATETIME(6),
    replay_actor VARBINARY(128),
    replay_reason VARBINARY(512),
    UNIQUE (source_id, source_key, input_hash),
    INDEX (source_id, sequence_id),
    FOREIGN KEY (source_id) REFERENCES raddle_mysql_external_sources (source_id)
) ENGINE=InnoDB;
