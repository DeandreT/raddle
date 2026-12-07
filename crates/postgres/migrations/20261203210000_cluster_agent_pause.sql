-- A paused row cannot have an owner, even if an older worker tries to claim it.
ALTER TABLE raddle_cluster_agents
    ADD COLUMN paused boolean NOT NULL DEFAULT false,
    ADD CONSTRAINT raddle_cluster_agents_pause_unowned
        CHECK (NOT paused OR (owner IS NULL AND name <> '_leader'));
