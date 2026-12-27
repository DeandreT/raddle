-- Keep the original ordinary-agent fence. Only explicitly enrolled view
-- versions without a live serving capability can be owned by a warm-up node.
CREATE OR REPLACE FUNCTION raddle_reject_warmup_cluster_owner() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.owner IS NOT NULL AND EXISTS (
        SELECT 1 FROM raddle_cluster_members m
        WHERE m.namespace=NEW.namespace AND m.instance=NEW.owner AND m.warmup
    ) AND (
        NEW.name = '_leader'
        OR NOT EXISTS (
            SELECT 1
            FROM raddle_cluster_namespaces n
            JOIN raddle_cluster_members m USING (namespace)
            WHERE n.namespace=NEW.namespace AND m.instance=NEW.owner
              AND m.expires_at>clock_timestamp() AND NEW.required_role=ANY(m.roles)
              AND n.configuration->'projection_views' ? NEW.name
        )
        OR EXISTS (
            SELECT 1 FROM raddle_cluster_members m
            WHERE m.namespace=NEW.namespace AND NOT m.warmup
              AND m.expires_at>clock_timestamp() AND NEW.required_role=ANY(m.roles)
        )
    ) THEN
        RAISE check_violation USING MESSAGE = 'warm-up member cannot own this agent';
    END IF;
    RETURN NEW;
END;
$$;
