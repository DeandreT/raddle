-- The timer cursor is an exclusive lower bound on the cron grid. Older
-- pollers need preschedule=false (no repairs) and a finite, non-null, dormant
-- next_due (manual dispatch still decodes that column).
ALTER TABLE raddle_recurring
    ADD COLUMN timer_namespace text,
    ADD COLUMN timer_agent text,
    ADD COLUMN timer_after timestamptz,
    ADD CONSTRAINT raddle_recurring_timer_binding CHECK (
        (timer_after IS NULL AND timer_namespace IS NULL AND timer_agent IS NULL)
        OR (timer_after IS NOT NULL AND isfinite(timer_after)
            AND timer_namespace IS NOT NULL AND timer_agent IS NOT NULL
            AND cron_expression IS NOT NULL AND NOT preschedule
            AND next_due = '262142-12-31 23:59:59.999999+00'::timestamptz
            AND cardinality(pending_jobs) = 0 AND NOT pending_needs_repair)
    ) NOT VALID;

-- Older control clients know only the original columns. A replacement
-- incarnation returns to ordinary scheduling. Resume skips the pause window.
CREATE FUNCTION raddle_recurring_timer_control() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.incarnation <> OLD.incarnation THEN
        NEW.timer_namespace := NULL;
        NEW.timer_agent := NULL;
        NEW.timer_after := NULL;
    ELSIF OLD.paused_at IS NOT NULL AND NEW.paused_at IS NULL
          AND NEW.timer_after IS NOT DISTINCT FROM OLD.timer_after THEN
        NEW.timer_after := GREATEST(OLD.timer_after, clock_timestamp());
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER raddle_recurring_timer_control
    BEFORE UPDATE OF incarnation, paused_at ON raddle_recurring
    FOR EACH ROW WHEN (OLD.timer_after IS NOT NULL)
    EXECUTE FUNCTION raddle_recurring_timer_control();
