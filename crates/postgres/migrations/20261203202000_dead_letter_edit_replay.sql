-- Keep duplicate admission tied to the bytes originally accepted, even when
-- an operator replaces the body for execution. Unedited jobs need no copy.
ALTER TABLE raddle_jobs ADD COLUMN admitted_envelope bytea;
