-- Freeze provisioning and assignment writers while copying the surviving state.
-- Follow the coordinator's namespace-before-assignment lock order.
LOCK TABLE raddle_cluster_namespaces, raddle_cluster_agents IN SHARE ROW EXCLUSIVE MODE;

-- No dependency on the placement row: deleting it must not delete authority.
CREATE TABLE raddle_cluster_agent_authority (
    namespace text NOT NULL REFERENCES raddle_cluster_namespaces(namespace),
    name text NOT NULL,
    required_role text NOT NULL,
    owner uuid,
    epoch bigint NOT NULL DEFAULT 0 CHECK (epoch >= 0),
    lease_until timestamptz,
    paused boolean NOT NULL DEFAULT false,
    insert_pending boolean NOT NULL DEFAULT true,
    PRIMARY KEY (namespace, name),
    CHECK ((owner IS NULL) = (lease_until IS NULL)),
    CHECK (NOT paused OR (owner IS NULL AND name <> '_leader'))
);

-- Never backfill an existing namespace's missing agent from configuration:
-- configuration cannot prove the last epoch or whether the agent was paused.
INSERT INTO raddle_cluster_agent_authority
    (namespace, name, required_role, owner, epoch, lease_until, paused, insert_pending)
SELECT namespace, name, required_role, owner, epoch, lease_until, paused, false
FROM raddle_cluster_agents;

CREATE FUNCTION raddle_seed_cluster_agent_authority() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO raddle_cluster_agent_authority(namespace, name, required_role)
    SELECT NEW.namespace, name, role
    FROM jsonb_each_text(NEW.configuration -> 'agents') AS agents(name, role);
    RETURN NEW;
END;
$$;

CREATE TRIGGER raddle_seed_cluster_agent_authority
AFTER INSERT ON raddle_cluster_namespaces
FOR EACH ROW EXECUTE FUNCTION raddle_seed_cluster_agent_authority();

CREATE FUNCTION raddle_sync_cluster_agent_authority() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        -- AFTER INSERT so a legacy connect's ON CONFLICT DO NOTHING on an
        -- intact row is harmless. A real insert cannot reseed a lost epoch.
        UPDATE raddle_cluster_agent_authority a SET insert_pending=false
        WHERE (a.namespace, a.name, a.required_role) = (NEW.namespace, NEW.name, NEW.required_role)
          AND (a.epoch, a.paused) = (NEW.epoch, NEW.paused)
          AND a.insert_pending
          AND a.owner IS NOT DISTINCT FROM NEW.owner
          AND a.lease_until IS NOT DISTINCT FROM NEW.lease_until;
    ELSIF (NEW.namespace, NEW.name, NEW.required_role) = (OLD.namespace, OLD.name, OLD.required_role)
      AND NEW.epoch >= OLD.epoch
      AND (NEW.owner IS NULL OR NEW.owner IS NOT DISTINCT FROM OLD.owner OR NEW.epoch > OLD.epoch)
    THEN
        -- Synchronize ordinary and pre-upgrade writers in their own transaction.
        UPDATE raddle_cluster_agent_authority a
        SET owner = NEW.owner, epoch = NEW.epoch, lease_until = NEW.lease_until, paused = NEW.paused
        WHERE (a.namespace, a.name, a.required_role) = (OLD.namespace, OLD.name, OLD.required_role)
          AND (a.epoch, a.paused) = (OLD.epoch, OLD.paused)
          AND a.owner IS NOT DISTINCT FROM OLD.owner
          AND a.lease_until IS NOT DISTINCT FROM OLD.lease_until;
    ELSE
        RAISE check_violation USING MESSAGE = 'invalid cluster agent authority transition';
    END IF;

    IF NOT FOUND THEN
        RAISE check_violation USING MESSAGE = 'placement does not match durable cluster agent authority';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER raddle_sync_cluster_agent_authority
AFTER INSERT OR UPDATE ON raddle_cluster_agents
FOR EACH ROW EXECUTE FUNCTION raddle_sync_cluster_agent_authority();
