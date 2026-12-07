ALTER TABLE raddle_cluster_members ADD COLUMN warmup boolean NOT NULL DEFAULT false;

-- Older acquisition SQL does not know about the mode. Refuse that write as
-- well. The membership mode is fixed at registration for that incarnation.
CREATE FUNCTION raddle_reject_warmup_cluster_owner() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.owner IS NOT NULL AND EXISTS (
        SELECT 1 FROM raddle_cluster_members m
        WHERE m.namespace=NEW.namespace AND m.instance=NEW.owner AND m.warmup
    ) THEN
        RAISE check_violation USING MESSAGE = 'warm-up member cannot own ordinary agents or leadership';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER raddle_reject_warmup_cluster_owner
BEFORE INSERT OR UPDATE OF owner ON raddle_cluster_agents
FOR EACH ROW EXECUTE FUNCTION raddle_reject_warmup_cluster_owner();
