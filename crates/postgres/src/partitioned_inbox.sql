CREATE TABLE IF NOT EXISTS raddle_partitioned_inbox_profile (
    singleton boolean PRIMARY KEY CHECK (singleton),
    identity_mode smallint NOT NULL CHECK (identity_mode IN (0,1))
);

CREATE TABLE IF NOT EXISTS raddle_partitioned_inbox (
    tenant text NOT NULL,
    identity_destination text NOT NULL,
    destination text NOT NULL,
    message_id uuid NOT NULL,
    state text NOT NULL,
    queue_order bigint GENERATED ALWAYS AS IDENTITY,
    available_at timestamptz NOT NULL,
    envelope bytea NOT NULL,
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    handled_until timestamptz,
    PRIMARY KEY (tenant, identity_destination, message_id, state),
    CHECK ((state = 'handled') = (handled_until IS NOT NULL))
) PARTITION BY LIST (state);

CREATE TABLE IF NOT EXISTS raddle_partitioned_inbox_incoming
    PARTITION OF raddle_partitioned_inbox FOR VALUES IN ('incoming');
CREATE TABLE IF NOT EXISTS raddle_partitioned_inbox_scheduled
    PARTITION OF raddle_partitioned_inbox FOR VALUES IN ('scheduled');
CREATE TABLE IF NOT EXISTS raddle_partitioned_inbox_handled
    PARTITION OF raddle_partitioned_inbox FOR VALUES IN ('handled');

CREATE INDEX IF NOT EXISTS raddle_partitioned_inbox_pending
    ON raddle_partitioned_inbox_incoming (tenant, destination, available_at, queue_order);
CREATE INDEX IF NOT EXISTS raddle_partitioned_inbox_due
    ON raddle_partitioned_inbox_scheduled (tenant, available_at, queue_order);
CREATE INDEX IF NOT EXISTS raddle_partitioned_inbox_retention
    ON raddle_partitioned_inbox_handled (tenant, handled_until);
