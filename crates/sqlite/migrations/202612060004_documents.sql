CREATE TABLE raddle_documents (
    tenant TEXT NOT NULL CHECK (length(CAST(tenant AS BLOB)) BETWEEN 1 AND 128),
    collection TEXT NOT NULL CHECK (length(CAST(collection AS BLOB)) BETWEEN 1 AND 128),
    document_id TEXT NOT NULL CHECK (length(CAST(document_id AS BLOB)) BETWEEN 1 AND 128),
    document BLOB NOT NULL CHECK (length(document) BETWEEN 1 AND 1048576),
    PRIMARY KEY (tenant, collection, document_id)
);
