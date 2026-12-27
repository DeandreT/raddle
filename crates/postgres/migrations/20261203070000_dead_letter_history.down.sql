LOCK TABLE raddle_jobs IN SHARE ROW EXCLUSIVE MODE;
LOCK TABLE raddle_dead_letter_history IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM raddle_dead_letter_history) THEN
        RAISE EXCEPTION 'cannot drop retained dead-letter history';
    END IF;
END
$$;
DROP TRIGGER raddle_capture_dead_letter ON raddle_jobs;
DROP FUNCTION raddle_record_dead_letter();
DROP TABLE raddle_dead_letter_history;
