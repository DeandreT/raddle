CREATE TABLE raddle_native_queue (
    tenant_key RAW(128) NOT NULL,
    destination_key RAW(128) NOT NULL,
    message_id RAW(16) NOT NULL,
    queue_phase CHAR(1 BYTE) NOT NULL,
    envelope BLOB NOT NULL,
    available_at TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    CONSTRAINT raddle_native_queue_pk PRIMARY KEY (tenant_key, destination_key, message_id),
    CONSTRAINT raddle_native_queue_phase CHECK (queue_phase IN ('S', 'Q', 'C'))
)
