ALTER TABLE raddle_mysql_native_queue_items
    ADD COLUMN archived_at DATETIME(6),
    ADD COLUMN archive_revision BIGINT UNSIGNED NOT NULL DEFAULT 0;
