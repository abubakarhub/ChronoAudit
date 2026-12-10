-- Policy lab (Databricks SQL / AI/BI dashboard dataset). Named parameter markers bind
-- the inputs; nothing is formatted into the SQL string.
--   :as_of TIMESTAMP, :cap DECIMAL, :approval_threshold DECIMAL, :category STRING ('ALL' = all)
WITH population AS (
    SELECT claim_id, department_id, category, amount, eligible
    FROM silver_expenses_hist
    WHERE recorded_from <= :as_of
      AND (recorded_to > :as_of OR recorded_to IS NULL)
      AND status = 'APPROVED'
      AND (:category = 'ALL' OR category = :category)
),
replay AS (
    SELECT *, CASE WHEN eligible THEN least(amount, CAST(:cap AS DECIMAL(18, 2))) ELSE amount END AS simulated_amount
    FROM population
)
SELECT department_id,
       count(*)                                          AS claims,
       sum(amount)                                       AS baseline,
       sum(simulated_amount)                             AS simulated,
       sum(amount - simulated_amount)                    AS savings,
       count_if(amount > simulated_amount)               AS affected_claims,
       count_if(amount > CAST(:approval_threshold AS DECIMAL(18, 2))) AS review_flags
FROM replay
GROUP BY department_id
ORDER BY department_id;
