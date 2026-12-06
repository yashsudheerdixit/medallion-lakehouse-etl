-- Build SCD Type 2 Customer Dimension from Silver customer snapshots.
-- 1. Deduplicates multiple updates within the same (customer_id, updated_at) instant.
-- 2. Computes a SHA-256 hash of tracked Type 2 attributes (full_name, email, country, segment).
-- 3. Uses LAG() to collapse consecutive no-op snapshots where tracked attributes did not change.
-- 4. Uses LEAD() to compute [effective_from, effective_to) intervals and is_current flag.
-- 5. Generates a deterministic surrogate key customer_sk = SHA-256(customer_id || effective_from).
--
-- View expected: silver_customers_all

WITH ranked_snapshots AS (
    SELECT
        customer_id,
        full_name,
        email,
        country,
        segment,
        updated_at,
        batch_date,
        _ingested_at,
        SHA2(CONCAT_WS('||',
            COALESCE(full_name, ''),
            COALESCE(email, ''),
            COALESCE(country, ''),
            COALESCE(segment, '')
        ), 256) AS record_hash,
        ROW_NUMBER() OVER (
            PARTITION BY customer_id, updated_at
            ORDER BY batch_date DESC, _ingested_at DESC
        ) AS _same_ts_rn
    FROM silver_customers_all
),
unique_ts_snapshots AS (
    SELECT *
    FROM ranked_snapshots
    WHERE _same_ts_rn = 1
),
with_prev_hash AS (
    SELECT
        *,
        LAG(record_hash) OVER (
            PARTITION BY customer_id
            ORDER BY updated_at ASC, batch_date ASC
        ) AS prev_record_hash
    FROM unique_ts_snapshots
),
changed_versions AS (
    SELECT *
    FROM with_prev_hash
    WHERE prev_record_hash IS NULL OR record_hash != prev_record_hash
),
scd2_intervals AS (
    SELECT
        SHA2(CONCAT_WS('||', customer_id, CAST(updated_at AS STRING)), 256) AS customer_sk,
        customer_id,
        full_name,
        email,
        country,
        segment,
        record_hash,
        updated_at AS effective_from,
        LEAD(updated_at) OVER (
            PARTITION BY customer_id
            ORDER BY updated_at ASC, batch_date ASC
        ) AS effective_to,
        CASE
            WHEN LEAD(updated_at) OVER (
                PARTITION BY customer_id
                ORDER BY updated_at ASC, batch_date ASC
            ) IS NULL THEN TRUE
            ELSE FALSE
        END AS is_current,
        batch_date AS source_batch_date
    FROM changed_versions
)
SELECT
    customer_sk,
    customer_id,
    full_name,
    email,
    country,
    segment,
    record_hash,
    effective_from,
    effective_to,
    is_current,
    source_batch_date
FROM scd2_intervals
