-- The placement row can be lost. Its last committed generation and restrictions
-- must survive independently, including writes by pre-upgrade coordinators.
LOCK TABLE raddle_cluster_namespaces, raddle_cluster_agents IN SHARE ROW EXCLUSIVE MODE;

CREATE TABLE raddle_cluster_agent_authority (
    namespace text NOT NULL REFERENCES raddle_cluster_namespaces(namespace),
    name text NOT NULL,
    required_role text NOT NULL,
    epoch bigint NOT NULL CHECK (epoch >= 0),
    owner uuid,
    lease_until timestamptz,
    paused boolean NOT NULL,
    pinned_node uuid,
    PRIMARY KEY (namespace, name)
);

-- Never manufacture a fence for a missing pre-upgrade placement. Read the
-- optional fields by name so an older schema can still add pause/pin columns.
INSERT INTO raddle_cluster_agent_authority
SELECT namespace, name, required_role, epoch, owner, lease_until,
       coalesce((to_jsonb(a)->>'paused')::boolean, false),
       (to_jsonb(a)->>'pinned_node')::uuid
FROM raddle_cluster_agents a;

-- Only an actual namespace INSERT can enroll a new key at zero. ON CONFLICT
-- reconnects do not run this trigger.
CREATE FUNCTION raddle_enroll_agent_authority() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO raddle_cluster_agent_authority(namespace,name,required_role,epoch,paused)
    SELECT NEW.namespace, key, value, 0, false
    FROM jsonb_each_text(NEW.configuration->'agents');
    RETURN NEW;
END;
$$;
CREATE TRIGGER raddle_enroll_agent_authority AFTER INSERT ON raddle_cluster_namespaces
    FOR EACH ROW EXECUTE FUNCTION raddle_enroll_agent_authority();

CREATE FUNCTION raddle_record_agent_authority() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    held boolean := coalesce((to_jsonb(NEW)->>'paused')::boolean, false);
    pin uuid := (to_jsonb(NEW)->>'pinned_node')::uuid;
BEGIN
    UPDATE raddle_cluster_agent_authority a
       SET epoch=NEW.epoch, owner=NEW.owner, lease_until=NEW.lease_until,
           paused=held, pinned_node=pin
     WHERE a.namespace=NEW.namespace AND a.name=NEW.name
       AND a.required_role=NEW.required_role
       AND (NEW.epoch > a.epoch OR
            (NEW.epoch=a.epoch AND (NEW.owner IS NULL OR NEW.owner=a.owner)))
       AND (TG_OP='UPDATE' OR (
            held=a.paused AND pin IS NOT DISTINCT FROM a.pinned_node
            AND NEW.owner IS NOT DISTINCT FROM a.owner
            AND (a.owner IS NULL OR NEW.epoch > a.epoch)));
    IF NOT FOUND THEN
        RAISE check_violation USING MESSAGE = 'missing or conflicting cluster agent authority';
    END IF;
    RETURN NEW;
END;
$$;
-- AFTER INSERT is important: existing rows skipped by ON CONFLICT DO NOTHING
-- must not be mistaken for attempts to reset the generation.
CREATE TRIGGER raddle_record_agent_authority AFTER INSERT OR UPDATE ON raddle_cluster_agents
    FOR EACH ROW EXECUTE FUNCTION raddle_record_agent_authority();
