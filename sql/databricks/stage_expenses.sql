WITH typed AS (
    SELECT NULLIF(trim(claim_id), '')                AS claim_id,
           NULLIF(trim(employee_id), '')             AS employee_id,
           NULLIF(trim(department_id), '')           AS department_id,
           upper(NULLIF(trim(category), ''))         AS category,
           try_cast(claim_date AS DATE)              AS claim_date,
           try_cast(amount AS DECIMAL(18, 2))        AS amount,
           try_cast(eligible AS BOOLEAN)             AS eligible,
           upper(trim(status))                       AS status,
           try_cast(source_updated_at AS TIMESTAMP)  AS source_updated_at,
           coalesce(upper(NULLIF(trim(op), '')), 'UPSERT') AS op,
           source_row
    FROM bronze_expenses
    WHERE batch_id = :batch_id
)
SELECT t.*,
       CASE WHEN t.claim_id IS NULL                             THEN 'MISSING_KEY'
            WHEN t.source_updated_at IS NULL                    THEN 'INVALID_TIMESTAMP'
            WHEN t.op NOT IN ('UPSERT', 'DELETE')               THEN 'INVALID_OP'
            WHEN t.op = 'DELETE'                                THEN NULL
            WHEN t.employee_id IS NULL OR t.category IS NULL    THEN 'MISSING_FIELD'
            WHEN t.claim_date IS NULL                           THEN 'INVALID_DATE'
            WHEN t.amount IS NULL                               THEN 'INVALID_AMOUNT'
            WHEN t.amount < 0                                   THEN 'NEGATIVE_AMOUNT'
            WHEN t.eligible IS NULL                             THEN 'INVALID_FLAG'
            WHEN t.status IS NULL
                 OR t.status NOT IN ('APPROVED', 'REJECTED', 'PENDING') THEN 'INVALID_STATUS'
            WHEN t.category NOT IN ('TRAVEL', 'LODGING', 'MEALS', 'SUPPLIES', 'TRAINING') THEN 'INVALID_CATEGORY'
            WHEN d.department_id IS NULL                        THEN 'ORPHAN_DEPARTMENT'
       END AS reason_code
FROM typed t
LEFT JOIN (SELECT DISTINCT department_id FROM silver_departments) d ON d.department_id = t.department_id
