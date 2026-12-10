# Databricks notebook source
# MAGIC %md
# MAGIC # 01_ingest: Bronze (append-only raw data + lineage)
# MAGIC
# MAGIC Every column is read as a string so malformed values survive for the quarantine report.
# MAGIC Two layers of retry safety:
# MAGIC 1. `batch_log`: a batch already loaded is skipped; a batch whose files changed is refused.
# MAGIC 2. Delta idempotent writes: `txnAppId` + `txnVersion` make Delta skip an append it has
# MAGIC    already committed, even if the job dies between the write and the `batch_log` update.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

dbutils.widgets.dropdown("batch_id", "batch_1", list(BATCHES), "Batch")
batch_id = dbutils.widgets.get("batch_id")
meta = BATCHES[batch_id]

# COMMAND ----------

import hashlib
from pyspark.sql import functions as F
from pyspark.sql.window import Window

batch_dir = f"{RAW}/{batch_id}"
checksums = {}
for name in sorted(os.listdir(batch_dir)):
    if name.endswith(".csv"):
        with open(f"{batch_dir}/{name}", "rb") as f:
            checksums[name] = hashlib.sha256(f.read()).hexdigest()[:16]
checksum_json = json.dumps(checksums, sort_keys=True)

if batch_done(batch_id, "bronze"):
    stored = spark.sql("SELECT file_checksums FROM batch_log WHERE batch_id = :b AND stage = 'bronze'",
                       args={"b": batch_id}).first()[0]
    if stored != checksum_json:
        raise RuntimeError(f"{batch_id} was already loaded with different files; use a new batch_id.")
    dbutils.notebook.exit(f"{batch_id} already loaded: skipped (idempotent rerun)")

# COMMAND ----------

for entity in ENTITIES:
    path = f"{batch_dir}/{entity}.csv"
    if not os.path.exists(path):
        continue
    raw = (spark.read.option("header", True).option("quote", '"').option("escape", '"').csv(path))
    df = (raw
          .withColumn("batch_id", F.lit(batch_id))
          .withColumn("source_file", F.col("_metadata.file_name"))
          # Row number inside the file: the deterministic tie-breaker used by Silver dedup.
          .withColumn("source_row", F.row_number().over(Window.orderBy(F.monotonically_increasing_id())))
          .withColumn("ingested_at", F.current_timestamp()))
    (df.write.format("delta").mode("append")
       .option("mergeSchema", "true")
       .option("txnAppId", f"chronoaudit-bronze-{SCHEMA}-{entity}")
       .option("txnVersion", meta["seq"])
       .saveAsTable(f"bronze_{entity}"))
    n = df.count()
    log_run("bronze", entity, batch_id, rows_in=n, rows_inserted=n)
    print(f"bronze_{entity}: +{n}")

mark_batch(batch_id, "bronze", meta["recorded_at"], checksum_json)
