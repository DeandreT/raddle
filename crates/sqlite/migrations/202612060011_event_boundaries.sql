CREATE TABLE raddle_event_boundary_store (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    identity BLOB NOT NULL CHECK(length(identity)=16)
);
INSERT INTO raddle_event_boundary_store(singleton, identity) VALUES(1, randomblob(16));

CREATE TABLE raddle_event_tags (
    ordinal INTEGER PRIMARY KEY AUTOINCREMENT,
    tenant TEXT NOT NULL,
    event_id TEXT NOT NULL,
    tag TEXT NOT NULL,
    UNIQUE(tenant, event_id, tag),
    FOREIGN KEY(tenant, event_id) REFERENCES raddle_events(tenant, event_id) ON DELETE CASCADE
);
CREATE INDEX raddle_event_tags_query ON raddle_event_tags(tenant, tag, ordinal);
