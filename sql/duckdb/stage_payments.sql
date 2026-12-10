WITH typed AS (
    SELECT NULLIF(trim(payment_id), '')              AS payment_id,
           NULLIF(trim(invoice_id), '')              AS invoice_id,
           NULLIF(trim(vendor_id), '')               AS vendor_id,
           TRY_CAST(amount AS DECIMAL(18, 2))        AS amount,
           TRY_CAST(paid_at AS TIMESTAMP)            AS paid_at,
           reference,
           upper(trim(status))                       AS status,
           TRY_CAST(source_updated_at AS TIMESTAMP)  AS source_updated_at,
           'UPSERT'                                  AS op,
           source_row
    FROM bronze_payments
    WHERE batch_id = $batch_id
)
SELECT t.*,
       CASE WHEN payment_id IS NULL                            THEN 'MISSING_KEY'
            WHEN paid_at IS NULL OR source_updated_at IS NULL  THEN 'INVALID_DATE'
            WHEN amount IS NULL                                THEN 'INVALID_AMOUNT'
            WHEN amount < 0                                    THEN 'NEGATIVE_AMOUNT'
            WHEN status IS NULL
                 OR status NOT IN ('SETTLED', 'PENDING', 'FAILED', 'REVERSED')
                                                               THEN 'INVALID_STATUS'
            WHEN NOT EXISTS (SELECT 1 FROM silver_vendors v WHERE v.vendor_id = t.vendor_id)
                                                               THEN 'ORPHAN_VENDOR'
            -- Invoices exist only as lines; an invoice is known once any of its lines passed Silver.
            WHEN NOT EXISTS (SELECT 1 FROM silver_invoice_lines i WHERE i.invoice_id = t.invoice_id)
                                                               THEN 'ORPHAN_INVOICE'
       END AS reason_code
FROM typed t;
