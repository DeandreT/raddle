LOCK TABLE raddle_recurring IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM raddle_recurring
         WHERE paused_at IS NOT NULL OR trigger_requested_at IS NOT NULL OR preschedule
    ) THEN
        RAISE EXCEPTION 'cannot remove recurring controls with retained schedule state';
    END IF;
END
$$;
DROP INDEX raddle_recurring_controls_due;
DROP INDEX raddle_recurring_pending_jobs;
ALTER TABLE raddle_recurring
    DROP CONSTRAINT raddle_recurring_trigger_identity,
    DROP COLUMN paused_at, DROP COLUMN trigger_requested_at, DROP COLUMN trigger_id,
    DROP COLUMN preschedule, DROP COLUMN pending_needs_repair, DROP COLUMN pending_jobs;
