CREATE TABLE raddle_grouping_domains (
    name TEXT PRIMARY KEY NOT NULL,
    slot_count INTEGER NOT NULL CHECK(slot_count BETWEEN 1 AND 256)
);
CREATE TABLE raddle_grouping_endpoints (
    destination TEXT PRIMARY KEY NOT NULL,
    domain TEXT NOT NULL REFERENCES raddle_grouping_domains(name)
);

ALTER TABLE raddle_jobs ADD COLUMN grouping_domain TEXT REFERENCES raddle_grouping_domains(name);
ALTER TABLE raddle_jobs ADD COLUMN grouping_slot INTEGER;

CREATE INDEX raddle_grouping_active_slots
    ON raddle_jobs(grouping_domain, grouping_slot, lease_until)
    WHERE status='active' AND grouping_slot IS NOT NULL;

CREATE TRIGGER raddle_grouping_admission
BEFORE INSERT ON raddle_jobs
WHEN (NEW.kind='local' AND NEW.grouping_domain IS NOT
        (SELECT domain FROM raddle_grouping_endpoints WHERE destination=NEW.destination))
    OR (NEW.kind<>'local' AND NEW.grouping_domain IS NOT NULL)
    OR (NEW.grouping_slot IS NOT NULL AND
        (NEW.grouping_domain IS NULL OR NEW.grouping_slot < 0 OR NEW.grouping_slot >=
            (SELECT slot_count FROM raddle_grouping_domains WHERE name=NEW.grouping_domain)))
BEGIN
    SELECT RAISE(ABORT, 'invalid durable grouping admission');
END;

CREATE TRIGGER raddle_grouping_immutable
BEFORE UPDATE OF grouping_domain, grouping_slot, destination, kind ON raddle_jobs
WHEN NEW.grouping_domain IS NOT OLD.grouping_domain OR NEW.grouping_slot IS NOT OLD.grouping_slot
    OR (OLD.grouping_domain IS NOT NULL AND (NEW.destination IS NOT OLD.destination OR NEW.kind IS NOT OLD.kind))
BEGIN
    SELECT RAISE(ABORT, 'immutable durable grouping identity');
END;

CREATE TRIGGER raddle_grouping_replay
BEFORE UPDATE OF status ON raddle_jobs
WHEN OLD.status='dead' AND NEW.status='ready' AND NEW.kind='local' AND NEW.grouping_domain IS NOT
    (SELECT domain FROM raddle_grouping_endpoints WHERE destination=NEW.destination)
BEGIN
    SELECT RAISE(ABORT, 'incompatible durable grouping replay');
END;
