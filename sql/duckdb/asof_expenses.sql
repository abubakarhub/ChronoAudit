-- As-of reconstruction from the SCD2 history table (system time).
-- Works no matter what VACUUM or retention does, unlike Delta time travel.
SELECT claim_id, employee_id, department_id, category, claim_date, amount, eligible, status,
       recorded_from, recorded_to
FROM silver_expenses_hist
WHERE recorded_from <= $as_of
  AND (recorded_to > $as_of OR recorded_to IS NULL);
