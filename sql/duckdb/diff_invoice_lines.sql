WITH old AS (
    SELECT line_id, department_id, vendor_id, qty, unit_price, qty * unit_price AS line_amount
    FROM silver_invoice_lines_hist
    WHERE recorded_from <= $as_of_a AND (recorded_to > $as_of_a OR recorded_to IS NULL)
),
cur AS (
    SELECT line_id, department_id, vendor_id, qty, unit_price, qty * unit_price AS line_amount
    FROM silver_invoice_lines_hist
    WHERE recorded_from <= $as_of_b AND (recorded_to > $as_of_b OR recorded_to IS NULL)
)
SELECT coalesce(o.line_id, c.line_id)               AS record_id,
       coalesce(c.department_id, o.department_id)   AS department_id,
       coalesce(c.vendor_id, o.vendor_id)           AS vendor_id,
       o.line_amount AS old_amount, c.line_amount AS new_amount,
       o.qty AS old_qty, c.qty AS new_qty,
       coalesce(c.line_amount, 0) - coalesce(o.line_amount, 0) AS amount_delta,
       CASE WHEN o.line_id IS NULL THEN 'ADDED'
            WHEN c.line_id IS NULL THEN 'REMOVED'
            WHEN o.qty IS DISTINCT FROM c.qty
              OR o.unit_price IS DISTINCT FROM c.unit_price
              OR o.department_id IS DISTINCT FROM c.department_id THEN 'CHANGED'
            ELSE 'UNCHANGED' END                    AS change_type
FROM old o
FULL OUTER JOIN cur c ON o.line_id = c.line_id;
