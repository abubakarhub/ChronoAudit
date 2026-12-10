WITH typed AS (
    SELECT NULLIF(trim(policy_id), '')                 AS policy_id,
           TRY_CAST(version AS INTEGER)                AS version,
           TRY_CAST(effective_date AS DATE)            AS effective_date,
           TRY_CAST(cap AS DECIMAL(18, 2))             AS cap,
           TRY_CAST(approval_threshold AS DECIMAL(18, 2)) AS approval_threshold,
           TRY_CAST(discount_pct AS DECIMAL(5, 2))     AS discount_pct,
           upper(trim(status))                         AS status,
           description,
           CAST(NULL AS TIMESTAMP)                            AS source_updated_at,
           'UPSERT'                                    AS op,
           source_row
    FROM bronze_policies
    WHERE batch_id = :batch_id
)
SELECT *,
       CASE WHEN policy_id IS NULL OR version IS NULL                   THEN 'MISSING_KEY'
            WHEN effective_date IS NULL                                 THEN 'INVALID_DATE'
            WHEN cap IS NULL OR approval_threshold IS NULL
                 OR discount_pct IS NULL                                THEN 'INVALID_AMOUNT'
            WHEN cap < 0 OR approval_threshold < 0                      THEN 'NEGATIVE_AMOUNT'
            WHEN discount_pct NOT BETWEEN 0 AND 100                     THEN 'INVALID_PERCENT'
       END AS reason_code
FROM typed;
