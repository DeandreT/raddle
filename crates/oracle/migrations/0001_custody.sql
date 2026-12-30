CREATE TABLE raddle_custody (
    tenant_key RAW(128) NOT NULL,
    destination_key RAW(128) NOT NULL,
    lane CHAR(1 BYTE) NOT NULL,
    message_id RAW(16) NOT NULL,
    state CHAR(1 BYTE) NOT NULL,
    envelope BLOB NOT NULL,
    stored_at TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    handled_at TIMESTAMP WITH TIME ZONE,
    CONSTRAINT raddle_custody_pk PRIMARY KEY (tenant_key, destination_key, lane, message_id),
    CONSTRAINT raddle_custody_state CHECK (
        (lane = 'I' AND state = 'P' AND handled_at IS NULL) OR
        (lane = 'I' AND state = 'H' AND handled_at IS NOT NULL) OR
        (lane = 'O' AND state = 'O' AND handled_at IS NULL)
    )
)
