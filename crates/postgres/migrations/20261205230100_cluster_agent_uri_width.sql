-- Agent keys double as the address for URI-identified assignments and holds.
ALTER TABLE raddle_cluster_agents
    DROP CONSTRAINT raddle_cluster_agents_name_check,
    ADD CONSTRAINT raddle_cluster_agents_name_check CHECK (octet_length(name) BETWEEN 1 AND 500);
