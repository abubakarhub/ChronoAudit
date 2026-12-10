WITH typed AS (
    SELECT NULLIF(trim(line_id), '')                    AS line_id,
           NULLIF(trim(invoice_id), '')                 AS invoice_id,
           NULLIF(trim(vendor_id), '')                  AS vendor_id,
           NULLIF(trim(product_id), '')                 AS product_id,
           NULLIF(trim(department_id), '')              AS department_id,
           TRY_CAST(invoice_date AS DATE)               AS invoice_date,
           TRY_CAST(qty AS INTEGER)                     AS qty,
           TRY_CAST(unit_price AS DECIMAL(18, 2))       AS unit_price,
           upper(trim(currency))                        AS currency,
           coalesce(TRY_CAST(discount_eligible AS BOOLEAN), false) AS discount_eligible,
           TRY_CAST(source_updated_at AS TIMESTAMP)     AS source_updated_at,
           'UPSERT'                                     AS op,
           source_row
    FROM bronze_invoice_lines
    WHERE batch_id = $batch_id
)
SELECT t.*,
       CASE WHEN line_id IS NULL OR invoice_id IS NULL         THEN 'MISSING_KEY'
            WHEN invoice_date IS NULL                          THEN 'INVALID_DATE'
            WHEN source_updated_at IS NULL                     THEN 'INVALID_TIMESTAMP'
            WHEN qty IS NULL OR qty <= 0                       THEN 'NONPOSITIVE_QTY'
            WHEN unit_price IS NULL                            THEN 'INVALID_AMOUNT'
            WHEN unit_price < 0                                THEN 'NEGATIVE_AMOUNT'
            WHEN currency IS NULL OR currency NOT IN ('INR')   THEN 'INVALID_CURRENCY'
            WHEN NOT EXISTS (SELECT 1 FROM silver_vendors v WHERE v.vendor_id = t.vendor_id)
                                                               THEN 'ORPHAN_VENDOR'
            WHEN NOT EXISTS (SELECT 1 FROM silver_products p WHERE p.product_id = t.product_id)
                                                               THEN 'ORPHAN_PRODUCT'
            WHEN NOT EXISTS (SELECT 1 FROM silver_departments d WHERE d.department_id = t.department_id)
                                                               THEN 'ORPHAN_DEPARTMENT'
       END AS reason_code
FROM typed t;
