WITH typed AS (
    SELECT NULLIF(trim(line_id), '')                    AS line_id,
           NULLIF(trim(invoice_id), '')                 AS invoice_id,
           NULLIF(trim(vendor_id), '')                  AS vendor_id,
           NULLIF(trim(product_id), '')                 AS product_id,
           NULLIF(trim(department_id), '')              AS department_id,
           try_cast(invoice_date AS DATE)               AS invoice_date,
           try_cast(qty AS INT)                         AS qty,
           try_cast(unit_price AS DECIMAL(18, 2))       AS unit_price,
           upper(trim(currency))                        AS currency,
           coalesce(try_cast(discount_eligible AS BOOLEAN), false) AS discount_eligible,
           try_cast(source_updated_at AS TIMESTAMP)     AS source_updated_at,
           'UPSERT'                                     AS op,
           source_row
    FROM bronze_invoice_lines
    WHERE batch_id = :batch_id
)
SELECT t.*,
       CASE WHEN t.line_id IS NULL OR t.invoice_id IS NULL      THEN 'MISSING_KEY'
            WHEN t.invoice_date IS NULL                         THEN 'INVALID_DATE'
            WHEN t.source_updated_at IS NULL                    THEN 'INVALID_TIMESTAMP'
            WHEN t.qty IS NULL OR t.qty <= 0                    THEN 'NONPOSITIVE_QTY'
            WHEN t.unit_price IS NULL                           THEN 'INVALID_AMOUNT'
            WHEN t.unit_price < 0                               THEN 'NEGATIVE_AMOUNT'
            WHEN t.currency IS NULL OR t.currency NOT IN ('INR') THEN 'INVALID_CURRENCY'
            WHEN v.vendor_id IS NULL                            THEN 'ORPHAN_VENDOR'
            WHEN p.product_id IS NULL                           THEN 'ORPHAN_PRODUCT'
            WHEN d.department_id IS NULL                        THEN 'ORPHAN_DEPARTMENT'
       END AS reason_code
FROM typed t
LEFT JOIN (SELECT DISTINCT vendor_id FROM silver_vendors) v         ON v.vendor_id = t.vendor_id
LEFT JOIN (SELECT DISTINCT product_id FROM silver_products) p       ON p.product_id = t.product_id
LEFT JOIN (SELECT DISTINCT department_id FROM silver_departments) d ON d.department_id = t.department_id
