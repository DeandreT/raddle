ALTER TABLE raddle_mysql_stored_responses
    ADD INDEX raddle_mysql_stored_responses_store_expiry (expires_at);
