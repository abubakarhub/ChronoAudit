-- Compare two as-of points. Both sides are pinned explicitly; nothing reads "latest".
WITH old AS (
    SELECT claim_id, department_id, category, amount, status, eligible
    FROM silver_expenses_hist
    WHERE recorded_from <= $as_of_a AND (recorded_to > $as_of_a OR recorded_to IS NULL)
),
cur AS (
    SELECT claim_id, department_id, category, amount, status, eligible
    FROM silver_expenses_hist
    WHERE recorded_from <= $as_of_b AND (recorded_to > $as_of_b OR recorded_to IS NULL)
)
SELECT coalesce(o.claim_id, c.claim_id)            AS record_id,
       coalesce(c.department_id, o.department_id)  AS department_id,
       coalesce(c.category, o.category)            AS category,
       o.amount AS old_amount, c.amount AS new_amount,
       o.status AS old_status, c.status AS new_status,
       coalesce(c.amount, 0) - coalesce(o.amount, 0) AS amount_delta,
       CASE WHEN o.claim_id IS NULL THEN 'ADDED'
            WHEN c.claim_id IS NULL THEN 'REMOVED'
            WHEN o.amount IS DISTINCT FROM c.amount
              OR o.status IS DISTINCT FROM c.status
              OR o.eligible IS DISTINCT FROM c.eligible
              OR o.department_id IS DISTINCT FROM c.department_id
              OR o.category IS DISTINCT FROM c.category THEN 'CHANGED'
            ELSE 'UNCHANGED' END                   AS change_type
FROM old o
FULL OUTER JOIN cur c ON o.claim_id = c.claim_id;
