CREATE TABLE raddle_dead_letter_history (
    sequence bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant text NOT NULL,
    job_id uuid NOT NULL,
    message_id uuid NOT NULL,
    destination text NOT NULL,
    failure_group text NOT NULL,
    failed_at timestamptz NOT NULL,
    attempts integer NOT NULL
);

CREATE INDEX raddle_dead_letter_history_tenant
    ON raddle_dead_letter_history(tenant, sequence);
CREATE INDEX raddle_dead_letter_history_job
    ON raddle_dead_letter_history(tenant, job_id, sequence);
CREATE INDEX raddle_dead_letter_history_group
    ON raddle_dead_letter_history(tenant, failure_group, sequence);

CREATE FUNCTION raddle_record_dead_letter() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.status = 'dead' AND (TG_OP = 'INSERT' OR OLD.status <> 'dead') THEN
        INSERT INTO raddle_dead_letter_history
            (tenant, job_id, message_id, destination, failure_group, failed_at, attempts)
        VALUES (NEW.tenant, NEW.id, NEW.message_id, NEW.destination,
            CASE WHEN NEW.last_error COLLATE "C" ~ '^[a-z][a-z0-9_-]{0,63}$'
                 THEN NEW.last_error ELSE 'unclassified' END,
            clock_timestamp(), NEW.attempts);
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER raddle_capture_dead_letter
    AFTER INSERT OR UPDATE OF status ON raddle_jobs
    FOR EACH ROW WHEN (NEW.status = 'dead')
    EXECUTE FUNCTION raddle_record_dead_letter();
