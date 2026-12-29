-- All physical inputs for a provider/base use the same slot function.
-- Keep this binding across idle periods and process replacements.
CREATE TABLE raddle_native_slot_topologies (
    namespace text NOT NULL REFERENCES raddle_cluster_namespaces(namespace),
    topology text NOT NULL,
    slot_count integer NOT NULL CHECK (slot_count BETWEEN 1 AND 256),
    PRIMARY KEY (namespace, topology)
);

-- A live callback can outlast both its SQL lease and its broker connection.
-- Never cascade this guard from membership or the replaceable assignment.
CREATE TABLE raddle_native_slot_grants (
    namespace text NOT NULL REFERENCES raddle_cluster_namespaces(namespace),
    agent text NOT NULL,
    owner uuid NOT NULL,
    epoch bigint NOT NULL,
    token uuid NOT NULL,
    process_id bigint NOT NULL,
    process_domain text,
    PRIMARY KEY (namespace, agent)
);
