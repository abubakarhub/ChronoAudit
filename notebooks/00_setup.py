# Databricks notebook source
# MAGIC %md
# MAGIC # 00_setup: schema, volume and operational tables
# MAGIC
# MAGIC Unity Catalog uses three-level names: `catalog.schema.table`. Free Edition gives you a
# MAGIC workspace catalog; leave the `catalog` widget blank to use it.
# MAGIC
# MAGIC **Before running:** generate the CSVs locally (`python -m src.generate_data`) and upload the
# MAGIC `data/batch_1`, `data/batch_2` folders and `data/truth_labels.csv` into the volume created
# MAGIC below (Catalog Explorer > volume > Upload). Free Edition restricts outbound internet, so the
# MAGIC data is generated locally rather than downloaded inside a notebook.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

spark.sql("CREATE VOLUME IF NOT EXISTS raw COMMENT 'Synthetic ChronoAudit CSV batches'")

spark.sql("""
CREATE TABLE IF NOT EXISTS batch_log (
    batch_id STRING, stage STRING, status STRING, recorded_at TIMESTAMP,
    file_checksums STRING, finished_at TIMESTAMP)
COMMENT 'One row per batch and stage. A SUCCESS row makes reruns of that stage a no-op.'
""")

spark.sql("""
CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id STRING, stage STRING, entity STRING, batch_id STRING,
    rows_in BIGINT, rows_valid BIGINT, rows_quarantined BIGINT, rows_duplicate_dropped BIGINT,
    rows_inserted BIGINT, rows_updated BIGINT, rows_deleted BIGINT,
    status STRING, message STRING, started_at TIMESTAMP, finished_at TIMESTAMP)
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check the uploaded files

# COMMAND ----------

for batch_id in BATCHES:
    path = f"{RAW}/{batch_id}"
    files = sorted(os.listdir(path)) if os.path.exists(path) else []
    print(batch_id, "->", files or "MISSING: upload data/" + batch_id)
print("truth_labels.csv present:", os.path.exists(f"{RAW}/truth_labels.csv"))
