CREATE TABLE raddle_mysql_stored_responses (
    tenant VARBINARY(128) NOT NULL,
    operation VARBINARY(128) NOT NULL,
    request_key VARBINARY(128) NOT NULL,
    fingerprint BINARY(32) NOT NULL,
    response MEDIUMBLOB,
    PRIMARY KEY (tenant, operation, request_key)
) ENGINE=InnoDB;
