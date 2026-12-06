-- Data Quality observability mart comparing Bronze, Silver, and Quarantine row counts
-- across every batch_date and entity.
-- View expected: dq_layer_counts

SELECT
    batch_date,
    entity,
    COALESCE(bronze_rows, 0) AS bronze_rows,
    COALESCE(silver_rows, 0) AS silver_rows,
    COALESCE(quarantine_rows, 0) AS quarantine_rows,
    GREATEST(COALESCE(bronze_rows, 0) - COALESCE(silver_rows, 0) - COALESCE(quarantine_rows, 0), 0) AS dedup_filtered_rows,
    ROUND(
        CASE
            WHEN COALESCE(bronze_rows, 0) = 0 THEN 0.0
            ELSE (COALESCE(silver_rows, 0) * 100.0) / bronze_rows
        END,
        2
    ) AS pass_rate_pct,
    ROUND(
        CASE
            WHEN COALESCE(bronze_rows, 0) = 0 THEN 0.0
            ELSE (COALESCE(quarantine_rows, 0) * 100.0) / bronze_rows
        END,
        2
    ) AS quarantine_rate_pct,
    COALESCE(top_error_reason, 'NONE') AS top_error_reason
FROM dq_layer_counts
ORDER BY batch_date ASC, entity ASC
