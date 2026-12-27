ALTER TABLE raddle_custody ADD CONSTRAINT raddle_custody_schedule_ck CHECK (
    (lane = 'I' AND state = 'S' AND scheduled_at IS NOT NULL AND handled_at IS NULL) OR
    (lane = 'I' AND state = 'P' AND scheduled_at IS NULL AND handled_at IS NULL) OR
    (lane = 'I' AND state = 'H' AND scheduled_at IS NULL AND handled_at IS NOT NULL) OR
    (lane = 'O' AND state = 'O' AND scheduled_at IS NULL AND handled_at IS NULL)
)
