CREATE TABLE raddle_mysql_sagas (
    tenant VARBINARY(128) NOT NULL,
    kind VARBINARY(128) NOT NULL,
    correlation_id BINARY(16) NOT NULL,
    state JSON NOT NULL,
    PRIMARY KEY (tenant, kind, correlation_id)
) ENGINE=InnoDB;
