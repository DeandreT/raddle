-- The logical pin survives member turnover. Its current incarnation may be
-- absent, in which case nobody can own this agent until the node returns.
ALTER TABLE raddle_cluster_agents
    ADD COLUMN pinned_node uuid,
    ADD COLUMN pinned_owner uuid,
    ADD CONSTRAINT raddle_cluster_agent_pin_owner
        CHECK (
            (pinned_node IS NOT NULL OR pinned_owner IS NULL)
            AND (pinned_node IS NULL OR owner IS NULL OR (pinned_owner IS NOT NULL AND pinned_owner=owner))
        );
