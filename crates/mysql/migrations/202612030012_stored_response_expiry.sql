ALTER TABLE raddle_mysql_stored_responses
    ADD COLUMN expires_at DATETIME(6),
    ADD INDEX raddle_mysql_stored_responses_expiry (tenant, expires_at);
