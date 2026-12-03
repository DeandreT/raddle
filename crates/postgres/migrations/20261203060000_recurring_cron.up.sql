ALTER TABLE raddle_recurring
    ALTER COLUMN interval_us DROP NOT NULL,
    ADD COLUMN cron_expression text,
    ADD COLUMN cron_timezone text,
    ADD CONSTRAINT raddle_recurring_cadence CHECK (
        (interval_us IS NOT NULL AND cron_expression IS NULL AND cron_timezone IS NULL)
        OR (interval_us IS NULL AND cron_expression IS NOT NULL AND cron_timezone IS NOT NULL
            AND octet_length(cron_expression) BETWEEN 1 AND 512
            AND octet_length(cron_timezone) BETWEEN 1 AND 128 AND catch_up = 0)
    );
