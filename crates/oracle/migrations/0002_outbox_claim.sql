ALTER TABLE raddle_custody ADD (
    outbox_token RAW(16),
    outbox_after TIMESTAMP WITH TIME ZONE,
    outbox_refused NUMBER(1) DEFAULT 0 NOT NULL
        CONSTRAINT raddle_custody_refused_ck CHECK (outbox_refused IN (0, 1))
)
