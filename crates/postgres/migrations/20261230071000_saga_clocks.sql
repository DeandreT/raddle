-- Neither a job's completion nor the upgrade time dates an existing saga.
ALTER TABLE raddle_sagas
    ADD COLUMN last_modified timestamptz,
    ADD COLUMN completed_at timestamptz;
