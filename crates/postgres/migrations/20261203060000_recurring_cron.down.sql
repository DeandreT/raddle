LOCK TABLE raddle_recurring IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM raddle_recurring WHERE cron_expression IS NOT NULL) THEN
        RAISE EXCEPTION 'cannot remove recurring cron with retained definitions';
    END IF;
END
$$;
ALTER TABLE raddle_recurring
    DROP CONSTRAINT raddle_recurring_cadence,
    DROP COLUMN cron_expression,
    DROP COLUMN cron_timezone,
    ALTER COLUMN interval_us SET NOT NULL;
