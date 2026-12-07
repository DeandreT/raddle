CREATE TABLE raddle_event_streams (
    tenant TEXT NOT NULL,
    stream_id TEXT NOT NULL,
    aggregate_contract TEXT NOT NULL,
    epoch INTEGER NOT NULL CHECK(epoch BETWEEN 1 AND 2147483647),
    revision INTEGER NOT NULL CHECK(revision > 0),
    PRIMARY KEY (tenant, stream_id)
);

CREATE TABLE raddle_events (
    tenant TEXT NOT NULL,
    stream_id TEXT NOT NULL,
    revision INTEGER NOT NULL CHECK(revision > 0),
    event_id TEXT NOT NULL,
    envelope BLOB NOT NULL CHECK(length(envelope) <= 1048576),
    PRIMARY KEY (tenant, stream_id, revision),
    UNIQUE (tenant, event_id),
    FOREIGN KEY (tenant, stream_id) REFERENCES raddle_event_streams (tenant, stream_id)
);
