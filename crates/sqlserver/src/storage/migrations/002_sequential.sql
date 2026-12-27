IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE object_id=OBJECT_ID(N'[__schema__].[raddle_custody]') AND name=N'raddle_custody_sequential'
)
    CREATE UNIQUE CLUSTERED INDEX raddle_custody_sequential
        ON [__schema__].[raddle_custody](sequence_id);

IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE object_id=OBJECT_ID(N'[__schema__].[raddle_custody]') AND name=N'raddle_custody_due_ordered'
)
    CREATE INDEX raddle_custody_due_ordered
        ON [__schema__].[raddle_custody](tenant, lane, destination, state, available_at, sequence_id);
