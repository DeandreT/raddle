LOCK TABLE raddle_grouping_endpoints, raddle_jobs IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT FROM raddle_jobs WHERE ordered_sequence IS NOT NULL) THEN
        RAISE EXCEPTION 'cannot remove retained ordered handler custody';
    END IF;
END
$$;
DELETE FROM raddle_grouping_endpoints WHERE handler_plan IS NOT NULL;
ALTER TABLE raddle_grouping_endpoints DROP COLUMN handler_plan,
    ADD CONSTRAINT raddle_grouping_legacy_mode CHECK (mode IN ('direct','policy','batch'));
ALTER TABLE raddle_grouping_endpoints RENAME CONSTRAINT raddle_grouping_legacy_mode TO raddle_grouping_endpoints_mode_check;
ALTER TABLE raddle_jobs DROP COLUMN ordered_sequence, DROP COLUMN ordered_position,
    DROP COLUMN ordered_handler, DROP COLUMN ordered_copies;
