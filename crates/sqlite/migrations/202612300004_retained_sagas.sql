ALTER TABLE raddle_sagas ADD COLUMN completed INTEGER NOT NULL DEFAULT 0 CHECK(completed IN (0,1));
ALTER TABLE raddle_sagas ADD COLUMN completed_at INTEGER CHECK(completed_at IS NULL OR completed = 1);
CREATE INDEX raddle_saga_retirement ON raddle_sagas(tenant,kind,completed_at,id)
    WHERE completed = 1 AND completed_at IS NOT NULL;

-- Payload selectors need not put a saga ID in the envelope. Fence the inbox
-- sequence at retirement instead of trying to identify each pending message.
CREATE TABLE raddle_saga_retirements (
    tenant TEXT NOT NULL,
    kind TEXT NOT NULL,
    id TEXT NOT NULL,
    through_sequence INTEGER NOT NULL,
    PRIMARY KEY (tenant,kind,id)
) WITHOUT ROWID;

CREATE TRIGGER raddle_retire_completed_saga BEFORE DELETE ON raddle_sagas
WHEN OLD.completed = 1
BEGIN
    INSERT INTO raddle_saga_retirements(tenant,kind,id,through_sequence)
    VALUES(OLD.tenant, OLD.kind, OLD.id, COALESCE((SELECT seq FROM sqlite_sequence WHERE name='raddle_jobs'),0))
    ON CONFLICT(tenant,kind,id) DO UPDATE SET through_sequence=excluded.through_sequence;
END;
