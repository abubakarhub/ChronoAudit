-- R3: invoice lines with no valid contract on the invoice date.
-- A separate lookup tells "no agreement" apart from "expired" or "ambiguous" (a pair whose
-- contracts were quarantined for overlapping). Unmatched value is exposure, not a proven loss.
WITH unmatched AS (
    SELECT i.*
    FROM silver_invoice_lines i
    LEFT JOIN silver_contracts c
      ON  i.vendor_id = c.vendor_id
      AND i.product_id = c.product_id
      AND i.currency = c.currency
      AND i.invoice_date BETWEEN c.start_date AND c.end_date
    WHERE c.contract_id IS NULL
),
quarantined_pairs AS (
    SELECT DISTINCT json_extract_string(raw_record, '$.vendor_id')  AS vendor_id,
                    json_extract_string(raw_record, '$.product_id') AS product_id
    FROM quarantine_contracts
    WHERE reason_code = 'OVERLAPPING_CONTRACT'
),
classified AS (
    SELECT u.*,
           CASE
             WHEN EXISTS (SELECT 1 FROM quarantined_pairs q
                          WHERE q.vendor_id = u.vendor_id AND q.product_id = u.product_id)
                  THEN 'AMBIGUOUS_CONTRACT'
             WHEN EXISTS (SELECT 1 FROM silver_contracts c
                          WHERE c.vendor_id = u.vendor_id AND c.product_id = u.product_id
                            AND c.end_date < u.invoice_date)
                  THEN 'EXPIRED_CONTRACT'
             WHEN EXISTS (SELECT 1 FROM silver_contracts c
                          WHERE c.vendor_id = u.vendor_id AND c.product_id = u.product_id
                            AND c.start_date > u.invoice_date)
                  THEN 'NOT_YET_STARTED'
             ELSE 'NO_CONTRACT'
           END AS coverage_status,
           (SELECT max(c.end_date) FROM silver_contracts c
             WHERE c.vendor_id = u.vendor_id AND c.product_id = u.product_id
               AND c.end_date < u.invoice_date) AS last_contract_end
    FROM unmatched u
)
SELECT 'R3'               AS rule_id,
       'invoice_line'     AS entity_type,
       line_id            AS entity_id,
       vendor_id,
       department_id,
       qty * unit_price   AS candidate_amount,
       json_object('invoice_id', invoice_id, 'product_id', product_id, 'invoice_date', invoice_date,
                   'qty', qty, 'unit_price', unit_price, 'coverage_status', coverage_status,
                   'last_contract_end', last_contract_end)::VARCHAR AS evidence_json
FROM classified;
