-- Never hand prepared custody to a reader that does not understand it.
LOCK TABLE raddle_grouping_endpoints, raddle_jobs, raddle_batches IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM raddle_jobs WHERE grouping_domain IS NOT NULL)
       OR EXISTS (SELECT 1 FROM raddle_batches WHERE grouping_domain IS NOT NULL) THEN
        RAISE EXCEPTION 'cannot remove durable grouping with retained grouped custody';
    END IF;
END
$$;

DROP TABLE raddle_batch_commit_recovery;
DROP TABLE raddle_batch_commit_guards;
DROP TABLE raddle_grouping_receipts;
ALTER TABLE raddle_batches
    DROP COLUMN grouping_domain, DROP COLUMN grouping_slots,
    DROP COLUMN grouping_slot, DROP COLUMN grouping_group;
ALTER TABLE raddle_jobs
    DROP COLUMN grouping_domain, DROP COLUMN grouping_slots,
    DROP COLUMN grouping_slot, DROP COLUMN grouping_group;
DROP TABLE raddle_grouping_endpoints;
DROP TABLE raddle_grouping_domains;
