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
