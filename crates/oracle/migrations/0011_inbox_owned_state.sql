ALTER TABLE raddle_custody ADD CONSTRAINT raddle_custody_owned_ck CHECK (
    (lane = 'I' AND state = 'N' AND inbox_owner IS NOT NULL AND handled_at IS NULL) OR
    (lane = 'I' AND state IN ('P','S') AND inbox_owner IS NULL AND handled_at IS NULL) OR
    (lane = 'I' AND state = 'H' AND inbox_owner IS NULL AND handled_at IS NOT NULL) OR
    (lane = 'O' AND state = 'O' AND inbox_owner IS NULL AND handled_at IS NULL)
)
