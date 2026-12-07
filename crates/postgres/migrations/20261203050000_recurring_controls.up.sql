ALTER TABLE raddle_recurring
    ADD COLUMN paused_at timestamptz CHECK (isfinite(paused_at)),
    ADD COLUMN trigger_requested_at timestamptz CHECK (isfinite(trigger_requested_at)),
    ADD COLUMN trigger_id uuid,
    ADD COLUMN preschedule boolean NOT NULL DEFAULT false,
    ADD COLUMN pending_needs_repair boolean NOT NULL DEFAULT false,
    ADD COLUMN pending_jobs uuid[] NOT NULL DEFAULT '{}' CHECK (cardinality(pending_jobs) <= 256),
    ADD CONSTRAINT raddle_recurring_trigger_identity
        CHECK ((trigger_id IS NULL) = (trigger_requested_at IS NULL));

CREATE INDEX raddle_recurring_controls_due ON raddle_recurring(next_due)
    WHERE NOT cancelled AND paused_at IS NULL;
CREATE INDEX raddle_recurring_pending_jobs ON raddle_recurring USING gin(pending_jobs)
    WHERE cardinality(pending_jobs) > 0;
