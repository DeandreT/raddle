-- Re-creating a completed key must not make an old revision-one snapshot valid.
-- Existing rows keep the empty token; every new insert sets a fresh one.
ALTER TABLE raddle_sagas ADD COLUMN incarnation BLOB NOT NULL DEFAULT X'';
