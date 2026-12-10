WITH typed AS (
    SELECT NULLIF(trim(vendor_id), '') AS vendor_id,
           NULLIF(trim(name), '')      AS name,
           upper(trim(status))         AS status,
           CAST(NULL AS TIMESTAMP)            AS source_updated_at,
           'UPSERT'                    AS op,
           source_row
    FROM bronze_vendors
    WHERE batch_id = :batch_id
)
SELECT *,
       CASE WHEN vendor_id IS NULL                       THEN 'MISSING_KEY'
            WHEN name IS NULL                            THEN 'MISSING_FIELD'
            WHEN status NOT IN ('ACTIVE', 'INACTIVE')
                 OR status IS NULL                       THEN 'INVALID_STATUS'
       END AS reason_code
FROM typed;
