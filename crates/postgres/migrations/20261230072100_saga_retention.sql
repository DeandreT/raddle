ALTER TABLE raddle_sagas ADD COLUMN incarnation uuid NOT NULL DEFAULT gen_random_uuid();

-- A v1 timeout carries only a tenant-scoped key and a signed bigint.
-- Reserve all previously issued numbers, even after the state is gone.
CREATE TABLE raddle_saga_retired_keys (
    tenant text NOT NULL,
    kind text NOT NULL,
    correlation text NOT NULL,
    timer_floor bigint NOT NULL CHECK (timer_floor >= 0),
    PRIMARY KEY (tenant,kind,correlation)
);

CREATE INDEX raddle_saga_retention ON raddle_sagas(tenant,kind,completed_at,correlation)
    WHERE completed AND completed_at IS NOT NULL;
