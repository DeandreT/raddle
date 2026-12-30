IF OBJECT_ID(N'[__schema__].[raddle_custody]', N'U') IS NULL
BEGIN
    CREATE TABLE [__schema__].[raddle_custody] (
        sequence_id bigint IDENTITY NOT NULL,
        tenant varbinary(128) NOT NULL,
        source varbinary(128) NOT NULL,
        destination varbinary(128) NOT NULL,
        lane smallint NOT NULL CHECK (lane IN (1,2,3)),
        message_id binary(16) NOT NULL,
        envelope varbinary(max) NOT NULL,
        admitted_at bigint NOT NULL,
        available_at bigint NOT NULL,
        state smallint NOT NULL DEFAULT 0 CHECK (state IN (0,1,2)),
        failure_code varbinary(64) NULL,
        failure_episode bigint NOT NULL DEFAULT 0 CHECK (failure_episode >= 0),
        failed_at bigint NULL,
        PRIMARY KEY NONCLUSTERED (tenant, lane, destination, source, message_id)
    );
    CREATE INDEX raddle_custody_due ON [__schema__].[raddle_custody]
        (tenant, lane, destination, state, available_at);
END;

IF OBJECT_ID(N'[__schema__].[raddle_sagas]', N'U') IS NULL
BEGIN
    CREATE TABLE [__schema__].[raddle_sagas] (
        tenant varbinary(128) NOT NULL,
        category varbinary(128) NOT NULL,
        saga_id varbinary(128) NOT NULL,
        version bigint NOT NULL CHECK (version > 0),
        state nvarchar(max) NULL CHECK (state IS NULL OR ISJSON(state) = 1),
        PRIMARY KEY (tenant, category, saga_id)
    );
END;

IF OBJECT_ID(N'[__schema__].[raddle_documents]', N'U') IS NULL
BEGIN
    CREATE TABLE [__schema__].[raddle_documents] (
        tenant varbinary(128) NOT NULL,
        collection varbinary(128) NOT NULL,
        document_id varbinary(128) NOT NULL,
        version bigint NOT NULL CHECK (version > 0),
        document nvarchar(max) NOT NULL CHECK (ISJSON(document) = 1),
        PRIMARY KEY (tenant, collection, document_id)
    );
END;

IF OBJECT_ID(N'[__schema__].[raddle_event_streams]', N'U') IS NULL
BEGIN
    CREATE TABLE [__schema__].[raddle_event_streams] (
        tenant varbinary(128) NOT NULL,
        stream_id binary(16) NOT NULL,
        revision bigint NOT NULL CHECK (revision > 0),
        PRIMARY KEY (tenant, stream_id)
    );
END;

IF OBJECT_ID(N'[__schema__].[raddle_events]', N'U') IS NULL
BEGIN
    CREATE TABLE [__schema__].[raddle_events] (
        tenant varbinary(128) NOT NULL,
        stream_id binary(16) NOT NULL,
        revision bigint NOT NULL CHECK (revision > 0),
        event_id binary(16) NOT NULL,
        envelope varbinary(max) NOT NULL,
        PRIMARY KEY (tenant, stream_id, revision),
        UNIQUE (tenant, event_id),
        FOREIGN KEY (tenant, stream_id) REFERENCES [__schema__].[raddle_event_streams](tenant, stream_id)
    );
END;

IF OBJECT_ID(N'[__schema__].[raddle_event_checkpoints]', N'U') IS NULL
BEGIN
    CREATE TABLE [__schema__].[raddle_event_checkpoints] (
        tenant varbinary(128) NOT NULL,
        projection varbinary(128) NOT NULL,
        stream_id binary(16) NOT NULL,
        revision bigint NOT NULL CHECK (revision >= 0),
        PRIMARY KEY (tenant, projection, stream_id),
        FOREIGN KEY (tenant, stream_id) REFERENCES [__schema__].[raddle_event_streams](tenant, stream_id)
    );
END;
