-- R2a: settled payments repeating the same invoice, vendor and amount (review candidates).
WITH ranked AS (
    SELECT *,
           row_number()             OVER w AS rn,
           first_value(payment_id)  OVER w AS first_payment_id,
           first_value(reference)   OVER w AS first_reference,
           first_value(paid_at)     OVER w AS first_paid_at
    FROM silver_payments
    WHERE status = 'SETTLED'
    WINDOW w AS (PARTITION BY invoice_id, vendor_id, amount ORDER BY paid_at, payment_id)
),
invoice_dept AS (SELECT invoice_id, min(department_id) AS department_id FROM silver_invoice_lines GROUP BY invoice_id)
SELECT 'R2a' AS rule_id, 'payment' AS entity_type, r.payment_id AS entity_id, r.vendor_id, d.department_id,
       r.amount AS candidate_amount,
       to_json(named_struct('invoice_id', r.invoice_id, 'original_payment_id', r.first_payment_id,
                            'original_reference', r.first_reference, 'original_paid_at', r.first_paid_at,
                            'candidate_reference', r.reference, 'candidate_paid_at', r.paid_at,
                            'repeat_number', r.rn)) AS evidence_json
FROM ranked r
LEFT JOIN invoice_dept d ON d.invoice_id = r.invoice_id
WHERE r.rn > 1
