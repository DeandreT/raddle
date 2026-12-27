-- Application identities persist across registration incarnations. A profile
-- is descriptive and never substitutes for the member UUID or an agent fence.
CREATE TABLE raddle_cluster_node_profiles (
    namespace text NOT NULL REFERENCES raddle_cluster_namespaces(namespace),
    node_id uuid NOT NULL,
    node_number bigint GENERATED ALWAYS AS IDENTITY NOT NULL UNIQUE,
    label text NOT NULL CHECK (octet_length(label) BETWEEN 1 AND 128),
    roles text[] NOT NULL CHECK (cardinality(roles) BETWEEN 1 AND 32),
    control_uri text NOT NULL CHECK (octet_length(control_uri) BETWEEN 1 AND 500),
    version text NOT NULL CHECK (octet_length(version) BETWEEN 1 AND 64),
    PRIMARY KEY (namespace, node_id)
);

ALTER TABLE raddle_cluster_members
    ADD COLUMN node_id uuid,
    ADD FOREIGN KEY (namespace, node_id) REFERENCES raddle_cluster_node_profiles(namespace, node_id);

CREATE UNIQUE INDEX raddle_cluster_members_node_id
    ON raddle_cluster_members(namespace, node_id) WHERE node_id IS NOT NULL;
