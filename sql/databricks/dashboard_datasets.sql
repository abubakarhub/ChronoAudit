-- Datasets for the Databricks AI/BI dashboard (one query per dataset).
-- Every page carries the "Synthetic demo data" label in a text widget.

-- [overview_kpis] latest snapshot headline numbers
SELECT * FROM gold_kpi_summary
WHERE snapshot_id = (SELECT max(snapshot_id) FROM gold_kpi_summary);

-- [findings_by_rule]
SELECT snapshot_id, rule_id, rule_name, count(*) AS findings, sum(candidate_amount) AS candidate_amount
FROM gold_findings GROUP BY ALL ORDER BY snapshot_id, rule_id;

-- [vendor_ranking] top vendors by candidate amount, latest snapshot
SELECT f.vendor_id, v.name AS vendor_name, count(*) AS findings, sum(f.candidate_amount) AS candidate_amount,
       count_if(f.severity = 'HIGH') AS high_findings
FROM gold_findings f LEFT JOIN silver_vendors v USING (vendor_id)
WHERE f.snapshot_id = (SELECT max(snapshot_id) FROM gold_findings)
GROUP BY ALL ORDER BY candidate_amount DESC LIMIT 20;

-- [findings_detail] evidence drilldown
SELECT finding_id, rule_id, rule_name, severity, entity_type, entity_id, vendor_id, department_id,
       candidate_amount, status, evidence_json
FROM gold_findings
WHERE snapshot_id = (SELECT max(snapshot_id) FROM gold_findings);

-- [data_health_quarantine]
SELECT 'expenses' AS source_table, reason_code, count(*) AS rows FROM quarantine_expenses GROUP BY ALL
UNION ALL SELECT 'invoice_lines', reason_code, count(*) FROM quarantine_invoice_lines GROUP BY ALL
UNION ALL SELECT 'payments', reason_code, count(*) FROM quarantine_payments GROUP BY ALL
UNION ALL SELECT 'contracts', reason_code, count(*) FROM quarantine_contracts GROUP BY ALL;

-- [data_health_runs]
SELECT * FROM pipeline_runs ORDER BY started_at DESC;

-- [rule_evaluation]
SELECT * FROM gold_rule_evaluation ORDER BY snapshot_id, rule_id;
