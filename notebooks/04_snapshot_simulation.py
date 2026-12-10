# Databricks notebook source
# MAGIC %md
# MAGIC # 04_snapshot_simulation: evaluation, time machine, policy lab
# MAGIC
# MAGIC 1. **Evaluate** the rules against `truth_labels` (this is the only notebook that reads them).
# MAGIC 2. **Time machine**: rebuild any past state from the SCD2 history table, diff two moments,
# MAGIC    then repeat the diff with Delta `VERSION AS OF` and explain why that is only a demo.
# MAGIC 3. **Policy lab**: replay a proposed expense policy on a frozen as-of population and save the run.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

dbutils.widgets.dropdown("batch_id", "batch_2", list(BATCHES), "Batch")
dbutils.widgets.text("cap", "5000", "Expense cap (INR)")
dbutils.widgets.text("approval_threshold", "10000", "Approval threshold (INR)")
dbutils.widgets.dropdown("category", "ALL", ["ALL", "TRAVEL", "LODGING", "MEALS", "SUPPLIES", "TRAINING"], "Category")
batch_id = dbutils.widgets.get("batch_id")
snapshot_id, as_of = BATCHES[batch_id]["snapshot_id"], BATCHES[batch_id]["recorded_at"]

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Evaluation against truth labels

# COMMAND ----------

(spark.read.option("header", True).csv(f"{RAW}/truth_labels.csv")
      .selectExpr("label_id", "anomaly_type", "source_table", "source_id",
                  "CAST(expected_amount AS DECIMAL(18,2)) AS expected_amount", "batch_id", "note")
      .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("eval_truth_labels"))

spark.sql("""CREATE TABLE IF NOT EXISTS gold_rule_evaluation (
    snapshot_id STRING, rule_id STRING, true_positives BIGINT, false_positives BIGINT, false_negatives BIGINT,
    precision DOUBLE, recall DOUBLE, expected_value DECIMAL(18,2), detected_value_tp DECIMAL(18,2),
    abs_value_error DECIMAL(18,2))""")
spark.sql("DELETE FROM gold_rule_evaluation WHERE snapshot_id = :snap", args={"snap": snapshot_id})

targets = {"R1": ["OVERPRICED_LINE"], "R2a": ["EXACT_DUPLICATE_PAYMENT"],
           "R2b": ["FUZZY_DUPLICATE_PAYMENT"], "R3": ["NO_CONTRACT", "EXPIRED_CONTRACT"]}
batches_in_scope = [b for b, m in BATCHES.items() if m["snapshot_id"] <= snapshot_id]
for rule_id, types in targets.items():
    spark.sql("""
        INSERT INTO gold_rule_evaluation
        WITH f AS (SELECT entity_id, candidate_amount FROM gold_findings WHERE snapshot_id = :snap AND rule_id = :rule),
             t AS (SELECT source_id, expected_amount FROM eval_truth_labels
                   WHERE array_contains(split(:types, ','), anomaly_type)
                     AND array_contains(split(:batches, ','), batch_id)),
             j AS (SELECT * FROM f FULL OUTER JOIN t ON f.entity_id = t.source_id),
             m AS (SELECT count_if(entity_id IS NOT NULL AND source_id IS NOT NULL) AS tp,
                          count_if(entity_id IS NOT NULL AND source_id IS NULL) AS fp,
                          count_if(entity_id IS NULL AND source_id IS NOT NULL) AS fn,
                          coalesce(sum(expected_amount), 0) AS expected,
                          coalesce(sum(CASE WHEN source_id IS NOT NULL THEN candidate_amount END), 0) AS detected,
                          coalesce(sum(CASE WHEN entity_id IS NOT NULL AND source_id IS NOT NULL
                                            THEN abs(candidate_amount - expected_amount) END), 0) AS err
                   FROM j)
        SELECT :snap, :rule, tp, fp, fn,
               CASE WHEN tp + fp > 0 THEN tp / (tp + fp) END, CASE WHEN tp + fn > 0 THEN tp / (tp + fn) END,
               expected, detected, err
        FROM m""", args={"snap": snapshot_id, "rule": rule_id, "types": ",".join(types),
                        "batches": ",".join(batches_in_scope)})

display(spark.sql("SELECT * FROM gold_rule_evaluation WHERE snapshot_id = :snap ORDER BY rule_id",
                  args={"snap": snapshot_id}))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Time machine (system of record: `silver_expenses_hist`)

# COMMAND ----------

as_of_a, as_of_b = BATCHES["batch_1"]["recorded_at"], BATCHES["batch_2"]["recorded_at"]
earliest = spark.sql("SELECT min(recorded_from) FROM silver_expenses_hist").first()[0]
if earliest is None or str(earliest) > as_of_a:
    raise LookupError(f"No history recorded at or before {as_of_a}; earliest is {earliest}. "
                      "Refusing to fabricate historical results.")

diff = spark.sql(read_sql("diff_expenses.sql"), args={"as_of_a": as_of_a, "as_of_b": as_of_b})
diff.createOrReplaceTempView("expense_diff")
display(spark.sql("""SELECT change_type, count(*) AS records, sum(amount_delta) AS amount_delta
                     FROM expense_diff GROUP BY change_type ORDER BY change_type"""))

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Reconciliation: total at A + every change = total at B (expect reconciles = true)
# MAGIC SELECT sum(coalesce(old_amount, 0)) AS total_a, sum(coalesce(new_amount, 0)) AS total_b,
# MAGIC        sum(coalesce(old_amount, 0)) + sum(amount_delta) = sum(coalesce(new_amount, 0)) AS reconciles
# MAGIC FROM expense_diff;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Secondary demo: the same diff with Delta time travel
# MAGIC Delta can query an earlier table version, but only while its data files and log are
# MAGIC retained: `delta.deletedFileRetentionDuration` defaults to 7 days and
# MAGIC `delta.logRetentionDuration` to 30 days, VACUUM removes old files, and recent runtimes
# MAGIC block time travel past the file-retention window. That is why the history table, not
# MAGIC `VERSION AS OF`, answers audit questions.

# COMMAND ----------

versions = {r.snapshot_id: r.delta_version for r in spark.sql(
    "SELECT snapshot_id, delta_version FROM snapshot_manifest WHERE table_name = 'silver_expenses'").collect()}
print("silver_expenses Delta versions per snapshot:", versions)
display(spark.sql("DESCRIBE HISTORY silver_expenses"))

if {"S001", "S002"} <= versions.keys():
    try:
        tt = spark.sql(f"""
            WITH old AS (SELECT claim_id, amount, status FROM silver_expenses VERSION AS OF {int(versions['S001'])}),
                 cur AS (SELECT claim_id, amount, status FROM silver_expenses VERSION AS OF {int(versions['S002'])})
            SELECT CASE WHEN o.claim_id IS NULL THEN 'ADDED' WHEN c.claim_id IS NULL THEN 'REMOVED'
                        WHEN NOT (o.amount <=> c.amount) OR NOT (o.status <=> c.status) THEN 'CHANGED'
                        ELSE 'UNCHANGED' END AS change_type, count(*) AS records
            FROM old o FULL OUTER JOIN cur c ON o.claim_id = c.claim_id GROUP BY 1 ORDER BY 1""")
        display(tt)
    except Exception as err:  # expected once retention has removed the old version
        print("Time travel unavailable for the pinned version (retention/VACUUM):", err)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Policy lab
# MAGIC Holds historical transactions fixed; does not model behaviour change, so savings are **modeled**.

# COMMAND ----------

from decimal import Decimal, InvalidOperation

try:
    cap = Decimal(dbutils.widgets.get("cap"))
    threshold = Decimal(dbutils.widgets.get("approval_threshold"))
except InvalidOperation:
    raise ValueError("cap and approval_threshold must be numbers")
if cap < 0 or threshold < 0:
    raise ValueError("cap and approval_threshold must be zero or more")
category = dbutils.widgets.get("category")

params = {"as_of": as_of, "cap": str(cap), "approval_threshold": str(threshold), "category": category}
result = spark.sql(read_sql("scenario_expense_cap.sql"), args=params)
result.createOrReplaceTempView("scenario_result")
display(result)

totals = spark.sql("""SELECT sum(claims) AS claims, sum(baseline) AS baseline, sum(simulated) AS simulated,
                             sum(savings) AS savings, sum(affected_claims) AS affected, sum(review_flags) AS flags
                      FROM scenario_result""").first()
rate = None if not totals.baseline or totals.baseline <= 0 else round(totals.savings / totals.baseline * 100, 2)
print(f"baseline={totals.baseline} simulated={totals.simulated} savings={totals.savings} "
      f"rate={'N/A' if rate is None else str(rate) + '%'} affected={totals.affected} review_flags={totals.flags}")

# COMMAND ----------

spark.sql("""CREATE TABLE IF NOT EXISTS scenario_runs (
    run_id STRING, snapshot_id STRING, as_of TIMESTAMP, policy_version STRING, parameters_json STRING,
    filters_json STRING, created_at TIMESTAMP, population_count BIGINT, baseline DECIMAL(18,2),
    simulated DECIMAL(18,2), savings DECIMAL(18,2), savings_rate DECIMAL(9,2), affected_count BIGINT,
    review_flags BIGINT, procurement_baseline DECIMAL(18,2), procurement_simulated DECIMAL(18,2),
    procurement_savings DECIMAL(18,2), rule_version STRING, code_commit STRING)""")

params_json = json.dumps({"cap": str(cap), "approval_threshold": str(threshold)}, sort_keys=True)
filters_json = json.dumps({"category": category}, sort_keys=True)
# Same inputs + same snapshot -> same run_id, so re-saving is a no-op.
spark.sql("""
    MERGE INTO scenario_runs t
    USING (SELECT concat('RUN-', substr(sha1(concat(:p, :f, :as_of, :rv)), 1, 10)) AS run_id) s
    ON t.run_id = s.run_id
    WHEN NOT MATCHED THEN INSERT (run_id, snapshot_id, as_of, policy_version, parameters_json, filters_json,
        created_at, population_count, baseline, simulated, savings, savings_rate, affected_count, review_flags,
        rule_version)
    VALUES (s.run_id, :snap, CAST(:as_of AS TIMESTAMP), 'notebook', :p, :f, current_timestamp(), :claims,
        CAST(:baseline AS DECIMAL(18,2)), CAST(:simulated AS DECIMAL(18,2)), CAST(:savings AS DECIMAL(18,2)),
        CAST(NULLIF(:rate, '') AS DECIMAL(9,2)), :affected, :flags, :rv)
""", args={"p": params_json, "f": filters_json, "as_of": as_of, "rv": RULE_VERSION, "snap": snapshot_id,
           "claims": int(totals.claims or 0), "baseline": str(totals.baseline or 0),
           "simulated": str(totals.simulated or 0), "savings": str(totals.savings or 0),
           "rate": "" if rate is None else str(rate),  # empty -> NULL (savings rate N/A) "affected": int(totals.affected or 0),
           "flags": int(totals.flags or 0)})
display(spark.sql("SELECT * FROM scenario_runs ORDER BY created_at DESC"))
