-- Deduplicate valid records per primary key using a deterministic window function.
-- Keeps the latest event by event timestamp (and ingestion timestamp as tie-breaker).
-- Views expected:
--   {source_view}: validated records containing {pk_col}, {ts_col}, _ingested_at

SELECT *
FROM (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY {pk_col}
            ORDER BY {ts_col} DESC, _ingested_at DESC
        ) AS _rn
    FROM {source_view}
) ranked
WHERE _rn = 1
