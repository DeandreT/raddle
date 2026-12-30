-- Keep existing document rows, bytes and positional inserts intact.
CREATE TABLE raddle_document_revisions (
    tenant TEXT NOT NULL,
    collection TEXT NOT NULL,
    document_id TEXT NOT NULL,
    revision INTEGER NOT NULL CHECK (typeof(revision) = 'integer' AND revision > 0),
    write_token BLOB NOT NULL CHECK (length(write_token) = 16),
    PRIMARY KEY (tenant, collection, document_id)
) WITHOUT ROWID;

INSERT INTO raddle_document_revisions
SELECT tenant, collection, document_id, 1, randomblob(16) FROM raddle_documents;

CREATE TRIGGER raddle_document_insert AFTER INSERT ON raddle_documents
BEGIN
    -- REPLACE may skip delete triggers when recursive triggers are disabled.
    INSERT OR REPLACE INTO raddle_document_revisions
    VALUES (NEW.tenant, NEW.collection, NEW.document_id, 1, randomblob(16));
END;

CREATE TRIGGER raddle_document_update AFTER UPDATE ON raddle_documents
BEGIN
    UPDATE raddle_document_revisions
    SET tenant = NEW.tenant, collection = NEW.collection, document_id = NEW.document_id,
        revision = revision + 1, write_token = randomblob(16)
    WHERE tenant = OLD.tenant AND collection = OLD.collection AND document_id = OLD.document_id;
END;

CREATE TRIGGER raddle_document_delete AFTER DELETE ON raddle_documents
BEGIN
    DELETE FROM raddle_document_revisions
    WHERE tenant = OLD.tenant AND collection = OLD.collection AND document_id = OLD.document_id;
END;
