# Databricks notebook source
# MAGIC %md
# MAGIC # 03_gold: leakage findings, KPI summary, snapshot manifest
# MAGIC
# MAGIC Findings are evidence-level (one row per invoice line or payment, with `evidence_json`)
# MAGIC and stamped with the batch's `snapshot_id`. Category totals are kept separate: an
# MAGIC overcharged line (R1) and a duplicate payment of the same invoice (R2a) can overlap.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

dbutils.widgets.dropdown("batch_id", "batch_1", list(BATCHES), "Batch")
batch_id = dbutils.widgets.get("batch_id")
snapshot_id, as_of = BATCHES[batch_id]["snapshot_id"], BATCHES[batch_id]["recorded_at"]

RULES = {
    "R1": ("Invoice price above contract", "rule_r1_overprice.sql"),
    "R2a": ("Exact duplicate payment", "rule_r2a_exact_duplicates.sql"),
    "R2b": ("Fuzzy duplicate payment", "rule_r2b_fuzzy_duplicates.sql"),
    "R3": ("No valid contract", "rule_r3_contract_coverage.sql"),
}
SEVERITY = """
    CASE
      WHEN rule_id IN ('R1', 'R2a') AND candidate_amount >= 50000 THEN 'HIGH'
      WHEN rule_id = 'R1' AND candidate_amount >= 10000            THEN 'MEDIUM'
      WHEN rule_id = 'R2a'                                         THEN 'MEDIUM'
      WHEN rule_id IN ('R2b', 'R3') AND candidate_amount >= 50000  THEN 'MEDIUM'
      ELSE 'LOW'
    END"""

# COMMAND ----------

spark.sql("""CREATE TABLE IF NOT EXISTS gold_findings (
    finding_id STRING, snapshot_id STRING, rule_id STRING, rule_name STRING, rule_version STRING,
    entity_type STRING, entity_id STRING, vendor_id STRING, department_id STRING,
    candidate_amount DECIMAL(18,2), severity STRING, evidence_json STRING, status STRING, detected_at TIMESTAMP)""")
spark.sql("""CREATE TABLE IF NOT EXISTS gold_kpi_summary (
    snapshot_id STRING, as_of TIMESTAMP, rule_version STRING,
    procurement_spend DECIMAL(18,2), invoice_lines BIGINT, payments_settled DECIMAL(18,2), payments BIGINT,
    reimbursement_approved DECIMAL(18,2), expense_claims BIGINT,
    r1_count BIGINT, r1_amount DECIMAL(18,2), r2a_count BIGINT, r2a_amount DECIMAL(18,2),
    r2b_count BIGINT, r2b_amount DECIMAL(18,2), r3_count BIGINT, r3_exposure DECIMAL(18,2),
    quarantined_rows BIGINT, computed_at TIMESTAMP)""")
spark.sql("""CREATE TABLE IF NOT EXISTS snapshot_manifest (
    snapshot_id STRING, table_name STRING, as_of TIMESTAMP, batch_id STRING, row_count BIGINT,
    content_hash STRING, delta_version BIGINT, rule_version STRING, code_commit STRING, seed INT,
    captured_at TIMESTAMP)""")

if batch_done(batch_id, "gold"):
    dbutils.notebook.exit(f"{snapshot_id} already built: skipped (idempotent rerun)")
later = [b for b in BATCHES if b > batch_id and batch_done(b, "silver")]
if later:
    raise RuntimeError(f"Silver already includes {later}; {snapshot_id} can no longer be computed from current state.")

# COMMAND ----------

args = {"snap": snapshot_id, "as_of": as_of, "rv": RULE_VERSION}
spark.sql("DELETE FROM gold_findings WHERE snapshot_id = :snap", args=args)
for rule_id, (name, sql_file) in RULES.items():
    spark.sql(f"""
        INSERT INTO gold_findings
        SELECT concat('F-', substr(md5(concat(rule_id, '|', entity_id)), 1, 12)), :snap, rule_id, :name, :rv,
               entity_type, entity_id, vendor_id, department_id, candidate_amount, {SEVERITY},
               evidence_json, 'OPEN', CAST(:as_of AS TIMESTAMP)
        FROM ({read_sql(sql_file)})""", args={**args, "name": name})

spark.sql("DELETE FROM gold_kpi_summary WHERE snapshot_id = :snap", args=args)
spark.sql("""
    INSERT INTO gold_kpi_summary
    WITH f AS (SELECT rule_id, count(*) AS n, sum(candidate_amount) AS amt
               FROM gold_findings WHERE snapshot_id = :snap GROUP BY rule_id),
         q AS (SELECT (SELECT count(*) FROM quarantine_contracts) + (SELECT count(*) FROM quarantine_invoice_lines)
                    + (SELECT count(*) FROM quarantine_payments) + (SELECT count(*) FROM quarantine_expenses) AS n)
    SELECT :snap, CAST(:as_of AS TIMESTAMP), :rv,
           (SELECT sum(qty * unit_price) FROM silver_invoice_lines), (SELECT count(*) FROM silver_invoice_lines),
           (SELECT sum(amount) FROM silver_payments WHERE status = 'SETTLED'), (SELECT count(*) FROM silver_payments),
           (SELECT sum(amount) FROM silver_expenses WHERE status = 'APPROVED'), (SELECT count(*) FROM silver_expenses),
           coalesce((SELECT n FROM f WHERE rule_id = 'R1'), 0),  coalesce((SELECT amt FROM f WHERE rule_id = 'R1'), 0),
           coalesce((SELECT n FROM f WHERE rule_id = 'R2a'), 0), coalesce((SELECT amt FROM f WHERE rule_id = 'R2a'), 0),
           coalesce((SELECT n FROM f WHERE rule_id = 'R2b'), 0), coalesce((SELECT amt FROM f WHERE rule_id = 'R2b'), 0),
           coalesce((SELECT n FROM f WHERE rule_id = 'R3'), 0),  coalesce((SELECT amt FROM f WHERE rule_id = 'R3'), 0),
           (SELECT n FROM q), current_timestamp()""", args=args)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Snapshot manifest
# MAGIC Binds row counts, a content hash, the Delta version, rule version, code commit and seed to
# MAGIC this snapshot. The Delta version is extra metadata for the time-travel demo; the history
# MAGIC tables remain the system of record.

# COMMAND ----------

dbutils.widgets.text("code_commit", "", "Git commit (optional)")
commit = dbutils.widgets.get("code_commit") or "unknown"
tables = ["silver_departments", "silver_vendors", "silver_products", "silver_policies", "silver_contracts",
          "silver_invoice_lines", "silver_invoice_lines_hist", "silver_payments", "silver_expenses",
          "silver_expenses_hist"]
spark.sql("DELETE FROM snapshot_manifest WHERE snapshot_id = :snap", args=args)
for t in tables:
    version = spark.sql(f"DESCRIBE HISTORY {t} LIMIT 1").first()["version"]
    spark.sql(f"""
        INSERT INTO snapshot_manifest
        SELECT :snap, :t, CAST(:as_of AS TIMESTAMP), :batch, count(*),
               md5(concat_ws('', sort_array(collect_list(row_hash)))),
               :version, :rv, :commit, :seed, current_timestamp()
        FROM {t}""", args={**args, "t": t, "batch": batch_id, "version": version, "commit": commit, "seed": SEED})

mark_batch(batch_id, "gold", as_of)
display(spark.sql("""SELECT rule_id, count(*) AS findings, sum(candidate_amount) AS candidate_amount
                     FROM gold_findings WHERE snapshot_id = :snap GROUP BY rule_id ORDER BY rule_id""", args=args))
