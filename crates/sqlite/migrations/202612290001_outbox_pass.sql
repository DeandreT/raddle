-- A pass spans many short writer transactions and external sends. Its lease
-- must survive connection changes and expire if the caller disappears.
CREATE TABLE raddle_outbox_pass (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    owner TEXT NOT NULL,
    lease_until INTEGER NOT NULL
);
