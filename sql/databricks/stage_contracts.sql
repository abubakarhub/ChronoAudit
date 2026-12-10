-- Databricks dialect. Spark limits correlated subqueries in SELECT, so FK checks use LEFT JOINs.
WITH typed AS (
    SELECT NULLIF(trim(contract_id), '')            AS contract_id,
           NULLIF(trim(vendor_id), '')              AS vendor_id,
           NULLIF(trim(product_id), '')             AS product_id,
           try_cast(start_date AS DATE)             AS start_date,
           try_cast(end_date AS DATE)               AS end_date,
           try_cast(agreed_price AS DECIMAL(18, 2)) AS agreed_price,
           upper(trim(currency))                    AS currency,
           CAST(NULL AS TIMESTAMP)                  AS source_updated_at,
           'UPSERT'                                 AS op,
           source_row
    FROM bronze_contracts
    WHERE batch_id = :batch_id
)
SELECT t.*,
       CASE WHEN t.contract_id IS NULL                          THEN 'MISSING_KEY'
            WHEN t.start_date IS NULL OR t.end_date IS NULL     THEN 'INVALID_DATE'
            WHEN t.end_date < t.start_date                      THEN 'INVALID_DATE_RANGE'
            WHEN t.agreed_price IS NULL                         THEN 'INVALID_AMOUNT'
            WHEN t.agreed_price < 0                             THEN 'NEGATIVE_AMOUNT'
            WHEN t.currency IS NULL OR t.currency NOT IN ('INR') THEN 'INVALID_CURRENCY'
            WHEN v.vendor_id IS NULL                            THEN 'ORPHAN_VENDOR'
            WHEN p.product_id IS NULL                           THEN 'ORPHAN_PRODUCT'
       END AS reason_code
FROM typed t
LEFT JOIN (SELECT DISTINCT vendor_id FROM silver_vendors) v   ON v.vendor_id = t.vendor_id
LEFT JOIN (SELECT DISTINCT product_id FROM silver_products) p ON p.product_id = t.product_id
