WITH typed AS (
    SELECT NULLIF(trim(payment_id), '')              AS payment_id,
           NULLIF(trim(invoice_id), '')              AS invoice_id,
           NULLIF(trim(vendor_id), '')               AS vendor_id,
           try_cast(amount AS DECIMAL(18, 2))        AS amount,
           try_cast(paid_at AS TIMESTAMP)            AS paid_at,
           reference,
           upper(trim(status))                       AS status,
           try_cast(source_updated_at AS TIMESTAMP)  AS source_updated_at,
           'UPSERT'                                  AS op,
           source_row
    FROM bronze_payments
    WHERE batch_id = :batch_id
)
SELECT t.*,
       CASE WHEN t.payment_id IS NULL                              THEN 'MISSING_KEY'
            WHEN t.paid_at IS NULL OR t.source_updated_at IS NULL  THEN 'INVALID_DATE'
            WHEN t.amount IS NULL                                  THEN 'INVALID_AMOUNT'
            WHEN t.amount < 0                                      THEN 'NEGATIVE_AMOUNT'
            WHEN t.status IS NULL
                 OR t.status NOT IN ('SETTLED', 'PENDING', 'FAILED', 'REVERSED') THEN 'INVALID_STATUS'
            WHEN v.vendor_id IS NULL                               THEN 'ORPHAN_VENDOR'
            WHEN i.invoice_id IS NULL                              THEN 'ORPHAN_INVOICE'
       END AS reason_code
FROM typed t
LEFT JOIN (SELECT DISTINCT vendor_id FROM silver_vendors) v        ON v.vendor_id = t.vendor_id
LEFT JOIN (SELECT DISTINCT invoice_id FROM silver_invoice_lines) i ON i.invoice_id = t.invoice_id
