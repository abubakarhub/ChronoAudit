-- Hypothetical negotiated discount, applied ONLY to invoice lines marked discount_eligible.
-- Procurement and reimbursement populations are disjoint, so their savings can be added.
WITH population AS (
    SELECT line_id, department_id, qty * unit_price AS amount, discount_eligible
    FROM silver_invoice_lines_hist
    WHERE recorded_from <= $as_of
      AND (recorded_to > $as_of OR recorded_to IS NULL)
      AND invoice_date BETWEEN $date_from AND $date_to
      AND (len($departments::VARCHAR[]) = 0 OR list_contains($departments::VARCHAR[], department_id))
)
SELECT count(*)                                         AS lines,
       count(*) FILTER (WHERE discount_eligible)        AS eligible_lines,
       coalesce(sum(amount), 0)                         AS baseline,
       coalesce(sum(CASE WHEN discount_eligible
                         -- multiply by a DECIMAL factor; dividing would silently produce a float
                         THEN round(amount * (1 - $discount_pct::DECIMAL(5, 2) * 0.01), 2)
                         ELSE amount END), 0)           AS simulated
FROM population;
