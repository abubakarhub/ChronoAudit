-- R2b: likely duplicates across DIFFERENT invoice numbers. Vendor + amount is the blocking key.
WITH p AS (
    SELECT payment_id, invoice_id, vendor_id, amount, paid_at, reference,
           regexp_replace(upper(reference), '[^A-Z0-9]', '')         AS ref_norm,
           NULLIF(regexp_extract(reference, '([1-9][0-9]*)', 1), '') AS ref_core
    FROM silver_payments
    WHERE status = 'SETTLED'
),
pairs AS (
    SELECT a.payment_id AS original_payment, b.payment_id AS candidate_payment, a.vendor_id, a.amount,
           a.invoice_id AS original_invoice, b.invoice_id AS candidate_invoice,
           a.reference AS ref_a, b.reference AS ref_b, a.paid_at AS paid_a, b.paid_at AS paid_b,
           levenshtein(a.ref_norm, b.ref_norm) AS edit_distance,
           a.ref_core = b.ref_core AS core_match
    FROM p a
    JOIN p b
      ON  a.vendor_id = b.vendor_id
      AND a.amount = b.amount
      AND a.payment_id < b.payment_id
      AND a.invoice_id <> b.invoice_id
      AND abs(datediff(b.paid_at, a.paid_at)) <= 30
),
matched AS (
    SELECT *, row_number() OVER (PARTITION BY candidate_payment ORDER BY edit_distance, original_payment) AS rn
    FROM pairs
    WHERE core_match OR edit_distance <= 2
),
invoice_dept AS (SELECT invoice_id, min(department_id) AS department_id FROM silver_invoice_lines GROUP BY invoice_id)
SELECT 'R2b' AS rule_id, 'payment' AS entity_type, m.candidate_payment AS entity_id, m.vendor_id, d.department_id,
       m.amount AS candidate_amount,
       to_json(named_struct('original_payment_id', m.original_payment, 'original_invoice_id', m.original_invoice,
                            'candidate_invoice_id', m.candidate_invoice, 'original_reference', m.ref_a,
                            'candidate_reference', m.ref_b, 'original_paid_at', m.paid_a,
                            'candidate_paid_at', m.paid_b, 'edit_distance', m.edit_distance,
                            'match_reason', CASE WHEN m.core_match THEN 'NUMERIC_CORE' ELSE 'EDIT_DISTANCE' END)) AS evidence_json
FROM matched m
LEFT JOIN invoice_dept d ON d.invoice_id = m.candidate_invoice
WHERE m.rn = 1
