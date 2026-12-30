-- One physical owner per actor type. Generations fence commits across session loss.
CREATE TABLE raddle_actor_slots (
    alias text PRIMARY KEY,
    generation uuid NOT NULL,
    backend integer NOT NULL
);

-- The first committed turn registers the actor. Passivation leaves this row intact.
CREATE TABLE raddle_actor_states (
    alias text NOT NULL,
    tenant text NOT NULL,
    actor_id uuid NOT NULL,
    revision bigint NOT NULL CHECK (revision > 0),
    state jsonb NOT NULL,
    PRIMARY KEY (alias, tenant, actor_id)
);

-- Separate custody keeps these deliveries out of ordinary worker claim scans.
CREATE TABLE raddle_actor_mailbox (
    sequence bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    alias text NOT NULL,
    tenant text NOT NULL,
    actor_id uuid NOT NULL,
    source text NOT NULL,
    message_id uuid NOT NULL,
    envelope bytea, -- NULL is an ordered passivation request
    status text NOT NULL DEFAULT 'ready' CHECK (status IN ('ready','completed','dead')),
    UNIQUE (alias, tenant, message_id)
);
CREATE INDEX raddle_actor_heads ON raddle_actor_mailbox(alias, tenant, actor_id, sequence) WHERE status='ready';
CREATE INDEX raddle_actor_ready ON raddle_actor_mailbox(alias, sequence) WHERE status='ready';
