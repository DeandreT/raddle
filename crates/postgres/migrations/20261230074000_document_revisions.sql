-- Evaluate the UUID once per upgraded table. A literal ADD COLUMN default
-- lets PostgreSQL supply the value for existing tuples without rewriting them.
-- The compare-and-set also matches tenant, collection, document ID and revision.
DO $upgrade$
BEGIN
    EXECUTE format(
        'ALTER TABLE raddle_documents
             ADD COLUMN revision BIGINT NOT NULL DEFAULT 1 CHECK (revision > 0),
             ADD COLUMN write_token UUID NOT NULL DEFAULT %L::uuid',
        gen_random_uuid()
    );
END;
$upgrade$;

ALTER TABLE raddle_documents ALTER COLUMN write_token SET DEFAULT gen_random_uuid();

-- Include legacy writers and the conflict branch of ordinary upserts.
-- A fresh token also fences delete/reinsert and rolled-back revision reuse.
CREATE FUNCTION raddle_advance_document_revision() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.revision := OLD.revision + 1;
    NEW.write_token := gen_random_uuid();
    RETURN NEW;
END;
$$;

CREATE TRIGGER raddle_document_revision BEFORE UPDATE ON raddle_documents
    FOR EACH ROW EXECUTE FUNCTION raddle_advance_document_revision();
