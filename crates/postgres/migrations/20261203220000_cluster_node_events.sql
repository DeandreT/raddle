CREATE TABLE raddle_cluster_node_events (
    id bigint GENERATED ALWAYS AS IDENTITY,
    namespace text NOT NULL REFERENCES raddle_cluster_namespaces(namespace),
    instance uuid NOT NULL,
    label text NOT NULL CHECK (octet_length(label) BETWEEN 1 AND 128),
    kind text NOT NULL CHECK (kind IN ('registered', 'departed')),
    recorded_at timestamptz NOT NULL,
    PRIMARY KEY (namespace, id)
);
