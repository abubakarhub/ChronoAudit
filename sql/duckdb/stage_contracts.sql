WITH typed AS (
    SELECT NULLIF(trim(contract_id), '')            AS contract_id,
           NULLIF(trim(vendor_id), '')              AS vendor_id,
           NULLIF(trim(product_id), '')             AS product_id,
           TRY_CAST(start_date AS DATE)             AS start_date,
           TRY_CAST(end_date AS DATE)               AS end_date,
           TRY_CAST(agreed_price AS DECIMAL(18, 2)) AS agreed_price,
           upper(trim(currency))                    AS currency,
           NULL::TIMESTAMP                          AS source_updated_at,
           'UPSERT'                                 AS op,
           source_row
    FROM bronze_contracts
    WHERE batch_id = $batch_id
)
SELECT t.*,
       CASE WHEN contract_id IS NULL                           THEN 'MISSING_KEY'
            WHEN start_date IS NULL OR end_date IS NULL        THEN 'INVALID_DATE'
            WHEN end_date < start_date                         THEN 'INVALID_DATE_RANGE'
            WHEN agreed_price IS NULL                          THEN 'INVALID_AMOUNT'
            WHEN agreed_price < 0                              THEN 'NEGATIVE_AMOUNT'
            WHEN currency IS NULL OR currency NOT IN ('INR')   THEN 'INVALID_CURRENCY'
            WHEN NOT EXISTS (SELECT 1 FROM silver_vendors v WHERE v.vendor_id = t.vendor_id)
                                                               THEN 'ORPHAN_VENDOR'
            WHEN NOT EXISTS (SELECT 1 FROM silver_products p WHERE p.product_id = t.product_id)
                                                               THEN 'ORPHAN_PRODUCT'
       END AS reason_code
FROM typed t;
