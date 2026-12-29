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

-- A pin change revokes the reservation in the same transaction, including
-- when an older coordinator sets the pin. Unpinning cannot revive it.
CREATE FUNCTION raddle_revoke_pinned_listener_move() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM raddle_listener_moves WHERE namespace=NEW.namespace AND name=NEW.name;
    RETURN NEW;
END;
$$;
CREATE TRIGGER raddle_revoke_pinned_listener_move
AFTER UPDATE OF pinned_node ON raddle_cluster_agents
FOR EACH ROW WHEN (OLD.pinned_node IS DISTINCT FROM NEW.pinned_node)
EXECUTE FUNCTION raddle_revoke_pinned_listener_move();
