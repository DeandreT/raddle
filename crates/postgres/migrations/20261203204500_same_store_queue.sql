-- Extend the kind constraint without dropping any kinds installed by earlier
-- migrations. Legacy workers still select only kind = 'remote'.
DO $$
DECLARE
    previous_check text;
BEGIN
    SELECT pg_get_expr(conbin, conrelid) INTO STRICT previous_check
    FROM pg_constraint
    WHERE conrelid = 'raddle_jobs'::regclass AND conname = 'raddle_jobs_kind_check';

    EXECUTE format(
        'ALTER TABLE raddle_jobs DROP CONSTRAINT raddle_jobs_kind_check,
         ADD CONSTRAINT raddle_jobs_kind_check CHECK ((%s) OR kind = %L)',
        previous_check, 'same-store-queue'
    );
END
$$;
