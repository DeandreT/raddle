CREATE TABLE raddle_dead_letter (
    tenant_key RAW(128) NOT NULL,
    destination_key RAW(128) NOT NULL,
    message_id RAW(16) NOT NULL,
    record_id RAW(16) DEFAULT SYS_GUID() NOT NULL,
    envelope BLOB NOT NULL,
    failure_code VARCHAR2(32 BYTE) NOT NULL,
    failure_message VARCHAR2(256 BYTE) NOT NULL,
    failed_at TIMESTAMP(9) WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    CONSTRAINT raddle_dead_letter_pk PRIMARY KEY (tenant_key, destination_key, message_id, record_id)
)
