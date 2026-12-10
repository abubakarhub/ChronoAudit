-- SECONDARY DEMO ONLY: the same diff using Delta time travel instead of the history table.
-- Pin both versions from snapshot_manifest. Default retention (delta.deletedFileRetentionDuration
-- = 7 days, delta.logRetentionDuration = 30 days) and VACUUM can make old versions unqueryable,
-- which is why silver_expenses_hist is the system of record.
-- Replace the two placeholders with delta_version values recorded in snapshot_manifest.
WITH old AS (SELECT claim_id, amount, status FROM silver_expenses VERSION AS OF 1),
     cur AS (SELECT claim_id, amount, status FROM silver_expenses VERSION AS OF 2)
SELECT coalesce(o.claim_id, c.claim_id) AS claim_id,
       o.amount AS old_amount, c.amount AS current_amount,
       CASE WHEN o.claim_id IS NULL THEN 'ADDED'
            WHEN c.claim_id IS NULL THEN 'REMOVED'
            WHEN NOT (o.amount <=> c.amount) OR NOT (o.status <=> c.status) THEN 'CHANGED'
            ELSE 'UNCHANGED' END AS change_type
FROM old o FULL OUTER JOIN cur c ON o.claim_id = c.claim_id;
