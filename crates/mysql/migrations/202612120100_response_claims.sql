CREATE TABLE raddle_mysql_response_claims (
    tenant VARBINARY(128) NOT NULL,
    operation VARBINARY(128) NOT NULL,
    request_key VARBINARY(128) NOT NULL,
    fingerprint BINARY(32) NOT NULL,
    attempt BINARY(16) NOT NULL,
    work_committed BOOLEAN NOT NULL DEFAULT FALSE,
    response MEDIUMBLOB,
    expires_at DATETIME(6) NOT NULL,
    PRIMARY KEY (tenant, operation, request_key),
    INDEX response_expiry (expires_at, tenant, operation, request_key),
    CHECK (work_committed OR response IS NULL)
) ENGINE=InnoDB;
