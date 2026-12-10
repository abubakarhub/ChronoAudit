-- Silver staging: type, trim and validate one Bronze batch. reason_code NULL = valid.
WITH typed AS (
    SELECT NULLIF(trim(department_id), '') AS department_id,
           NULLIF(trim(name), '')          AS name,
           CAST(NULL AS TIMESTAMP)                AS source_updated_at,
           'UPSERT'                        AS op,
           source_row
    FROM bronze_departments
    WHERE batch_id = :batch_id
)
SELECT *,
       CASE WHEN department_id IS NULL THEN 'MISSING_KEY'
            WHEN name IS NULL          THEN 'MISSING_FIELD'
       END AS reason_code
FROM typed;
