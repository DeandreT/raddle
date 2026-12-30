-- Existing rows have no reliable write time. Leave them unknown until saved.
ALTER TABLE raddle_sagas ADD COLUMN last_modified INTEGER;
