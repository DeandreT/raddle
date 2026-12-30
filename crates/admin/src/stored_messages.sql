-- Only grouped wire identities cross the connection. Fail the entire check
-- on malformed metadata rather than silently dropping or printing it.
WITH custody AS (
    -- PostgreSQL unescapes unrelated strings during JSON field lookup and
    -- cannot represent NUL in text. In this metadata-only copy, substitute
    -- another control character that can never make a contract name valid.
    SELECT replace(convert_from(envelope, 'UTF8'), E'\\u0000', E'\\u0001')::json AS wire,
           CASE WHEN status = 'dead' THEN 2
                WHEN scheduled_contract IS NOT NULL AND status = 'ready'
                     AND generation = 0 AND attempts = 0
                     AND owner IS NULL AND lease_until IS NULL THEN 1
                ELSE 0 END AS location
    FROM raddle_jobs
    WHERE tenant = $1 AND source = $2 AND destination = $3
      AND kind = 'local' AND status IN ('ready', 'active', 'dead')
      AND archived_at IS NULL
)
SELECT CASE WHEN json_typeof(wire->'contract') = 'string'
                 AND (wire->>'contract') COLLATE "C" ~ '^[a-z0-9][a-z0-9._-]{0,127}$'
            THEN wire->>'contract' END COLLATE "C" AS contract,
       CASE WHEN json_typeof(wire->'version') = 'number'
            THEN (wire->>'version')::bigint END AS version,
       location, count(*)
FROM custody
GROUP BY 1, 2, 3
ORDER BY 1, 2, 3
