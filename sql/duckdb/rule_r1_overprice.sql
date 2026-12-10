-- R1: invoice unit price exceeds the agreed contract price.
-- Assumes non-overlapping valid contracts (overlaps are quarantined in Silver), positive
-- quantities and comparable pre-tax prices. A line that matches more than one contract is
-- ambiguous and is left out of monetary totals.
WITH matches AS (
    SELECT i.line_id, i.invoice_id, i.vendor_id, i.product_id, i.department_id,
           i.invoice_date, i.qty, i.unit_price, c.contract_id, c.agreed_price,
           count(*) OVER (PARTITION BY i.line_id) AS n_matches
    FROM silver_invoice_lines i
    JOIN silver_contracts c
      ON  i.vendor_id = c.vendor_id
      AND i.product_id = c.product_id
      AND i.currency = c.currency
      AND i.invoice_date BETWEEN c.start_date AND c.end_date
)
SELECT 'R1'                                   AS rule_id,
       'invoice_line'                         AS entity_type,
       line_id                                AS entity_id,
       vendor_id,
       department_id,
       (unit_price - agreed_price) * qty      AS candidate_amount,
       json_object('invoice_id', invoice_id, 'product_id', product_id,
                   'invoice_date', invoice_date, 'qty', qty,
                   'unit_price', unit_price, 'agreed_price', agreed_price,
                   'contract_id', contract_id,
                   'overcharge_per_unit', unit_price - agreed_price)::VARCHAR AS evidence_json
FROM matches
WHERE n_matches = 1
  AND unit_price > agreed_price;
