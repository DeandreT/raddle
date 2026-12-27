ALTER TABLE raddle_custody ADD CONSTRAINT raddle_custody_due_ck CHECK (
    (state = 'S' AND scheduled_at IS NOT NULL) OR
    (state <> 'S' AND scheduled_at IS NULL)
)
