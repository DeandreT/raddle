ALTER TABLE raddle_events ADD COLUMN boundary_tags TEXT[] NOT NULL DEFAULT '{}';
CREATE INDEX raddle_event_boundary_tags ON raddle_events USING GIN (boundary_tags);
