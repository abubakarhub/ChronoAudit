WITH typed AS (
    SELECT NULLIF(trim(claim_id), '')                AS claim_id,
           NULLIF(trim(employee_id), '')             AS employee_id,
           NULLIF(trim(department_id), '')           AS department_id,
           upper(NULLIF(trim(category), ''))         AS category,
           TRY_CAST(claim_date AS DATE)              AS claim_date,
           TRY_CAST(amount AS DECIMAL(18, 2))        AS amount,
           TRY_CAST(eligible AS BOOLEAN)             AS eligible,
           upper(trim(status))                       AS status,
           TRY_CAST(source_updated_at AS TIMESTAMP)  AS source_updated_at,
           coalesce(upper(NULLIF(trim(op), '')), 'UPSERT') AS op,
           source_row
    FROM bronze_expenses
    WHERE batch_id = $batch_id
)
SELECT t.*,
       CASE WHEN claim_id IS NULL                              THEN 'MISSING_KEY'
            WHEN source_updated_at IS NULL                     THEN 'INVALID_TIMESTAMP'
            WHEN op NOT IN ('UPSERT', 'DELETE')                THEN 'INVALID_OP'
            -- A delete only needs its key and time; the remaining checks apply to upserts.
            WHEN op = 'DELETE'                                 THEN NULL
            WHEN employee_id IS NULL OR category IS NULL       THEN 'MISSING_FIELD'
            WHEN claim_date IS NULL                            THEN 'INVALID_DATE'
            WHEN amount IS NULL                                THEN 'INVALID_AMOUNT'
            WHEN amount < 0                                    THEN 'NEGATIVE_AMOUNT'
            WHEN eligible IS NULL                              THEN 'INVALID_FLAG'
            WHEN status IS NULL
                 OR status NOT IN ('APPROVED', 'REJECTED', 'PENDING') THEN 'INVALID_STATUS'
            WHEN category NOT IN ('TRAVEL', 'LODGING', 'MEALS', 'SUPPLIES', 'TRAINING')
                                                               THEN 'INVALID_CATEGORY'
            WHEN NOT EXISTS (SELECT 1 FROM silver_departments d WHERE d.department_id = t.department_id)
                                                               THEN 'ORPHAN_DEPARTMENT'
       END AS reason_code
FROM typed t;
