CREATE TABLE raddle_event_view_checkpoints (
    projection TEXT NOT NULL CHECK (octet_length(projection) BETWEEN 1 AND 128),
    version BIGINT NOT NULL CHECK (version BETWEEN 1 AND 4294967295),
    tenant TEXT NOT NULL,
    stream_id UUID NOT NULL,
    revision BIGINT NOT NULL DEFAULT 0 CHECK (revision >= 0),
    PRIMARY KEY (projection, version, tenant, stream_id),
    FOREIGN KEY (tenant, stream_id) REFERENCES raddle_event_streams(tenant, stream_id)
);
