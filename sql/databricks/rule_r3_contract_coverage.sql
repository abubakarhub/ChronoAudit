-- R3: invoice lines with no valid contract on the invoice date (exposure, not proven loss).
WITH unmatched AS (
    SELECT i.*
    FROM silver_invoice_lines i
    LEFT JOIN silver_contracts c
      ON  i.vendor_id = c.vendor_id AND i.product_id = c.product_id AND i.currency = c.currency
      AND i.invoice_date BETWEEN c.start_date AND c.end_date
    WHERE c.contract_id IS NULL
),
quarantined_pairs AS (
    SELECT DISTINCT get_json_object(raw_record, '$.vendor_id')  AS vendor_id,
                    get_json_object(raw_record, '$.product_id') AS product_id
    FROM quarantine_contracts WHERE reason_code = 'OVERLAPPING_CONTRACT'
),
pair_history AS (
    SELECT u.line_id,
           max(CASE WHEN c.end_date < u.invoice_date THEN 1 ELSE 0 END)   AS has_expired,
           max(CASE WHEN c.start_date > u.invoice_date THEN 1 ELSE 0 END) AS has_future,
           max(CASE WHEN c.end_date < u.invoice_date THEN c.end_date END) AS last_contract_end
    FROM unmatched u
    LEFT JOIN silver_contracts c ON c.vendor_id = u.vendor_id AND c.product_id = u.product_id
    GROUP BY u.line_id
)
SELECT 'R3' AS rule_id, 'invoice_line' AS entity_type, u.line_id AS entity_id, u.vendor_id, u.department_id,
       u.qty * u.unit_price AS candidate_amount,
       to_json(named_struct('invoice_id', u.invoice_id, 'product_id', u.product_id, 'invoice_date', u.invoice_date,
                            'qty', u.qty, 'unit_price', u.unit_price,
                            'coverage_status', CASE WHEN q.vendor_id IS NOT NULL THEN 'AMBIGUOUS_CONTRACT'
                                                    WHEN h.has_expired = 1 THEN 'EXPIRED_CONTRACT'
                                                    WHEN h.has_future = 1 THEN 'NOT_YET_STARTED'
                                                    ELSE 'NO_CONTRACT' END,
                            'last_contract_end', h.last_contract_end)) AS evidence_json
FROM unmatched u
JOIN pair_history h ON h.line_id = u.line_id
LEFT JOIN quarantined_pairs q ON q.vendor_id = u.vendor_id AND q.product_id = u.product_id
