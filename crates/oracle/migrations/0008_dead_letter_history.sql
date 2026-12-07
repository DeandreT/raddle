CREATE TABLE raddle_dead_letter_history (
    tenant_key RAW(128) NOT NULL,
    destination_key RAW(128) NOT NULL,
    message_id RAW(16) NOT NULL,
    replay_count NUMBER(19) NOT NULL,
    first_failed_at TIMESTAMP(9) WITH TIME ZONE NOT NULL,
    last_replayed_at TIMESTAMP(9) WITH TIME ZONE NOT NULL,
    CONSTRAINT raddle_dl_history_pk PRIMARY KEY (tenant_key, destination_key, message_id)
)
