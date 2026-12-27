CREATE TABLE raddle_documents (
    tenant TEXT NOT NULL CHECK (octet_length(tenant) BETWEEN 1 AND 128),
    collection TEXT NOT NULL CHECK (octet_length(collection) BETWEEN 1 AND 128),
    document_id TEXT NOT NULL CHECK (octet_length(document_id) BETWEEN 1 AND 128),
    document BYTEA NOT NULL CHECK (octet_length(document) BETWEEN 1 AND 1048576),
    PRIMARY KEY (tenant, collection, document_id)
);
