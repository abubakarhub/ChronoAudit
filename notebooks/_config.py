# Databricks notebook source
# MAGIC %md
# MAGIC # _config: shared settings for every ChronoAudit notebook
# MAGIC
# MAGIC Run from other notebooks with `%run ./_config`. It reads two widgets (catalog, schema),
# MAGIC switches to that schema and defines small helpers.
# MAGIC
# MAGIC **Status:** written against the Databricks Free Edition documentation (checked 9 Dec 2026)
# MAGIC and mirrored by the local DuckDB build, which *was* run and tested. These notebooks have
# MAGIC **not** been executed against a live workspace yet: run them cell by cell the first time.

# COMMAND ----------

import json
import os
import re

dbutils.widgets.text("catalog", "", "Catalog (blank = workspace default)")
dbutils.widgets.text("schema", "chronoaudit", "Schema")

CATALOG = dbutils.widgets.get("catalog").strip() or spark.sql("SELECT current_catalog()").first()[0]
SCHEMA = dbutils.widgets.get("schema").strip() or "chronoaudit"

# Catalog and schema names are identifiers, which cannot be bound as parameters, so they are
# validated instead. User-facing VALUES (dates, caps, thresholds) are always bound with args=.
for name in (CATALOG, SCHEMA):
    if not re.fullmatch(r"[A-Za-z0-9_]+", name):
        raise ValueError(f"Unsafe identifier: {name!r}")

SEED = 42
RULE_VERSION = "rules-v1.0"
BATCHES = {
    "batch_1": {"recorded_at": "2026-01-05 18:00:00", "snapshot_id": "S001", "seq": 1},
    "batch_2": {"recorded_at": "2026-02-10 18:00:00", "snapshot_id": "S002", "seq": 2},
}
ENTITIES = ["departments", "vendors", "products", "policies", "contracts", "invoice_lines", "payments", "expenses"]
RAW = f"/Volumes/{CATALOG}/{SCHEMA}/raw"

# In a Git folder the notebook's working directory is its own folder, so the shared SQL files
# are one level up. This keeps one copy of each rule for notebooks, SQL editor and dashboard.
SQL_DIR = os.path.normpath(os.path.join(os.getcwd(), "..", "sql", "databricks"))

spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
spark.sql(f"USE SCHEMA {SCHEMA}")


def read_sql(name: str) -> str:
    path = os.path.join(SQL_DIR, name)
    if not os.path.exists(path):
        raise FileNotFoundError(f"{path} not found. Clone the repo as a Git folder so ../sql is available.")
    with open(path, encoding="utf-8") as f:
        return f.read().strip().rstrip(";")


def batch_done(batch_id: str, stage: str) -> bool:
    if not spark.catalog.tableExists("batch_log"):
        return False
    return spark.sql("SELECT 1 FROM batch_log WHERE batch_id = :b AND stage = :s AND status = 'SUCCESS'",
                     args={"b": batch_id, "s": stage}).count() > 0


def mark_batch(batch_id: str, stage: str, recorded_at: str, checksums: str = "") -> None:
    spark.sql("""
        MERGE INTO batch_log t
        USING (SELECT :b AS batch_id, :s AS stage) s
        ON t.batch_id = s.batch_id AND t.stage = s.stage
        WHEN MATCHED THEN UPDATE SET status = 'SUCCESS', finished_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT (batch_id, stage, status, recorded_at, file_checksums, finished_at)
             VALUES (:b, :s, 'SUCCESS', CAST(:r AS TIMESTAMP), :c, current_timestamp())
    """, args={"b": batch_id, "s": stage, "r": recorded_at, "c": checksums})


def log_run(stage, entity, batch_id, **counts) -> None:
    cols = ["rows_in", "rows_valid", "rows_quarantined", "rows_duplicate_dropped",
            "rows_inserted", "rows_updated", "rows_deleted"]
    args = {"stage": stage, "entity": entity, "batch": batch_id, **{c: int(counts.get(c, 0)) for c in cols}}
    spark.sql(f"""
        INSERT INTO pipeline_runs
        SELECT uuid(), :stage, :entity, :batch, {', '.join(':' + c for c in cols)},
               'SUCCESS', NULL, current_timestamp(), current_timestamp()
    """, args=args)


print(f"Using {CATALOG}.{SCHEMA}; raw files in {RAW}; SQL in {SQL_DIR}")
