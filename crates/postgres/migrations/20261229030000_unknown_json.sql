-- Optional first-admission JSON is independent of canonical inbox identity.
ALTER TABLE raddle_jobs ADD COLUMN unknown_json bytea
    CHECK (octet_length(unknown_json) <= 1048576);

-- Also covers expiration, operator edits and terminal paths outside policy workers.
CREATE FUNCTION raddle_clear_unknown_json() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.unknown_json := NULL;
    RETURN NEW;
END;
$$;

CREATE TRIGGER raddle_clear_unknown_json
    BEFORE UPDATE OF status, envelope ON raddle_jobs
    FOR EACH ROW WHEN (OLD.unknown_json IS NOT NULL AND
        (NEW.status NOT IN ('ready','active') OR NEW.envelope IS DISTINCT FROM OLD.envelope))
    EXECUTE FUNCTION raddle_clear_unknown_json();
