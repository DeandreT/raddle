-- One bounded rendezvous per listener. The assignment remains authoritative.
CREATE TABLE raddle_listener_moves (
    namespace text NOT NULL,
    name text NOT NULL,
    plan uuid NOT NULL,
    leader uuid NOT NULL,
    leader_epoch bigint NOT NULL,
    source uuid NOT NULL,
    source_epoch bigint NOT NULL,
    destination uuid NOT NULL CHECK (destination <> source),
    expires_at timestamptz NOT NULL,
    phase text NOT NULL CHECK (phase IN ('offered','reserved','joined')),
    PRIMARY KEY (namespace, name),
    FOREIGN KEY (namespace, name) REFERENCES raddle_cluster_agents(namespace, name) ON DELETE CASCADE
);
