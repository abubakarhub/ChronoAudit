-- Replay a proposed expense policy on a FROZEN as-of population. Inputs are bound as
-- parameters, never formatted into the SQL string.
--   cap               : applied only to eligible approved claims, min(amount, cap)
--   approval_threshold: claims above it are flagged for review; spend is not reduced
WITH population AS (
    SELECT claim_id, department_id, category, amount, eligible
    FROM silver_expenses_hist
    WHERE recorded_from <= $as_of
      AND (recorded_to > $as_of OR recorded_to IS NULL)
      AND status = 'APPROVED'
      AND claim_date BETWEEN $date_from AND $date_to
      AND (len($categories::VARCHAR[]) = 0 OR list_contains($categories::VARCHAR[], category))
      AND (len($departments::VARCHAR[]) = 0 OR list_contains($departments::VARCHAR[], department_id))
),
replay AS (
    SELECT *, CASE WHEN eligible THEN least(amount, $cap::DECIMAL(18, 2)) ELSE amount END AS simulated_amount
    FROM population
)
SELECT department_id,
       count(*)                                                   AS claims,
       sum(amount)                                                AS baseline,
       sum(simulated_amount)                                      AS simulated,
       sum(amount - simulated_amount)                             AS savings,
       count(*) FILTER (WHERE amount > simulated_amount)          AS affected_claims,
       count(*) FILTER (WHERE amount > $approval_threshold::DECIMAL(18, 2)) AS review_flags
FROM replay
GROUP BY department_id
ORDER BY department_id;
