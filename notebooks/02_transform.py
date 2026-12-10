# Databricks notebook source
# MAGIC %md
# MAGIC # 02_transform: Silver (typed, validated, deduplicated) + SCD2 history
# MAGIC
# MAGIC Per entity, for one batch:
# MAGIC 1. **stage**: `try_cast` and validate (`sql/databricks/stage_<entity>.sql`); bad rows get a `reason_code`
# MAGIC 2. **cross-row checks**: overlapping contracts, conflicting duplicates (same key + same `source_updated_at`, different content)
# MAGIC 3. **quarantine**: rejected rows with their raw Bronze record
# MAGIC 4. **dedup**: one winner per business key, latest `source_updated_at`, then latest `source_row`
# MAGIC 5. **MERGE** into `silver_<entity>`, only when the incoming version is newer
# MAGIC 6. **history**: expenses and invoice lines keep SCD Type 2 versions with business time and system time
# MAGIC
# MAGIC Databricks does not enforce primary or foreign keys, and Delta commits are per table, so
# MAGIC every check is explicit and every step is safe to rerun. Serverless compute does not support
# MAGIC `df.cache()`, so intermediate results are written to small `_stg_*` / `_winners_*` tables.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

dbutils.widgets.dropdown("batch_id", "batch_1", list(BATCHES), "Batch")
batch_id = dbutils.widgets.get("batch_id")
recorded_at = BATCHES[batch_id]["recorded_at"]

# COMMAND ----------

MONEY = "DECIMAL(18,2)"
SPECS = {
    "departments": dict(key=["department_id"], cols={"department_id": "STRING", "name": "STRING"}, ts=False),
    "vendors": dict(key=["vendor_id"], cols={"vendor_id": "STRING", "name": "STRING", "status": "STRING"}, ts=False),
    "products": dict(key=["product_id"], cols={"product_id": "STRING", "name": "STRING", "category": "STRING",
                                               "list_price": MONEY}, ts=False),
    "policies": dict(key=["policy_id", "version"], cols={
        "policy_id": "STRING", "version": "INT", "effective_date": "DATE", "cap": MONEY,
        "approval_threshold": MONEY, "discount_pct": "DECIMAL(5,2)", "status": "STRING", "description": "STRING"},
        ts=False),
    "contracts": dict(key=["contract_id"], cols={
        "contract_id": "STRING", "vendor_id": "STRING", "product_id": "STRING", "start_date": "DATE",
        "end_date": "DATE", "agreed_price": MONEY, "currency": "STRING"}, ts=False),
    "invoice_lines": dict(key=["line_id"], cols={
        "line_id": "STRING", "invoice_id": "STRING", "vendor_id": "STRING", "product_id": "STRING",
        "department_id": "STRING", "invoice_date": "DATE", "qty": "INT", "unit_price": MONEY,
        "currency": "STRING", "discount_eligible": "BOOLEAN"}, ts=True, hist="invoice_date"),
    "payments": dict(key=["payment_id"], cols={
        "payment_id": "STRING", "invoice_id": "STRING", "vendor_id": "STRING", "amount": MONEY,
        "paid_at": "TIMESTAMP", "reference": "STRING", "status": "STRING"}, ts=True),
    "expenses": dict(key=["claim_id"], cols={
        "claim_id": "STRING", "employee_id": "STRING", "department_id": "STRING", "category": "STRING",
        "claim_date": "DATE", "amount": MONEY, "eligible": "BOOLEAN", "status": "STRING"},
        ts=True, hist="claim_date", delete=True),
}


def row_hash(cols):
    return "md5(concat_ws('|', " + ", ".join(f"coalesce(CAST({c} AS STRING), '<null>')" for c in cols) + "))"


for e, s in SPECS.items():
    cols = ", ".join(f"{c} {t}" for c, t in s["cols"].items())
    spark.sql(f"""CREATE TABLE IF NOT EXISTS silver_{e} (
        {cols}, row_hash STRING, source_updated_at TIMESTAMP, batch_id STRING, loaded_at TIMESTAMP)
        TBLPROPERTIES (delta.enableChangeDataFeed = true)""")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS quarantine_{e} (
        batch_id STRING, source_row BIGINT, business_key STRING, reason_code STRING,
        raw_record STRING, quarantined_at TIMESTAMP)""")
    if s.get("hist"):
        spark.sql(f"""CREATE TABLE IF NOT EXISTS silver_{e}_hist (
            {cols}, row_hash STRING,
            business_effective_date DATE COMMENT 'business time: when it happened',
            source_updated_at TIMESTAMP,
            superseded_source_ts TIMESTAMP,
            recorded_from TIMESTAMP COMMENT 'system time: when the platform learned this version',
            recorded_to TIMESTAMP COMMENT 'system time: when it was replaced; NULL = current',
            is_current BOOLEAN, version_op STRING, batch_id STRING)""")

# COMMAND ----------

if batch_done(batch_id, "silver"):
    dbutils.notebook.exit(f"{batch_id} already processed: skipped (idempotent rerun)")

# COMMAND ----------


def transform_entity(e: str) -> dict:
    s = SPECS[e]
    key, cols = s["key"], list(s["cols"])
    keys = ", ".join(key)
    on = " AND ".join(f"t.{k} = s.{k}" for k in key)
    args = {"batch_id": batch_id, "recorded_at": recorded_at}

    # 1. stage, materialised so later steps read one fixed result
    spark.sql(read_sql(f"stage_{e}.sql"), args={"batch_id": batch_id}) \
        .selectExpr("*", f"{row_hash(cols)} AS row_hash") \
        .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"_stg_{e}")

    # 2a. overlapping contracts: the agreed price would be ambiguous, so quarantine both sides
    if e == "contracts":
        spark.sql("""
            CREATE OR REPLACE TABLE _stg_contracts AS
            WITH valid AS (SELECT * FROM _stg_contracts WHERE reason_code IS NULL),
                 universe AS (SELECT contract_id, vendor_id, product_id, currency, start_date, end_date FROM valid
                              UNION ALL
                              SELECT contract_id, vendor_id, product_id, currency, start_date, end_date FROM silver_contracts),
                 overlapping AS (
                     SELECT DISTINCT v.contract_id FROM valid v JOIN universe o
                       ON o.vendor_id = v.vendor_id AND o.product_id = v.product_id AND o.currency = v.currency
                      AND o.contract_id <> v.contract_id
                      AND o.start_date <= v.end_date AND v.start_date <= o.end_date)
            SELECT s.* EXCEPT (reason_code),
                   CASE WHEN s.reason_code IS NULL AND o.contract_id IS NOT NULL THEN 'OVERLAPPING_CONTRACT'
                        ELSE s.reason_code END AS reason_code
            FROM _stg_contracts s LEFT JOIN overlapping o ON o.contract_id = s.contract_id""")

    # 2b. conflicting duplicates: same key and same latest source time, different content
    spark.sql(f"""
        CREATE OR REPLACE TABLE _stg_{e} AS
        WITH latest AS (
            SELECT *, max(source_updated_at) OVER (PARTITION BY {keys}) AS latest_ts
            FROM _stg_{e} WHERE reason_code IS NULL),
        conflicts AS (
            SELECT {keys} FROM latest
            WHERE source_updated_at <=> latest_ts
            GROUP BY {keys} HAVING count(DISTINCT concat(row_hash, op)) > 1)
        SELECT s.* EXCEPT (reason_code),
               CASE WHEN s.reason_code IS NULL AND c.{key[0]} IS NOT NULL THEN 'CONFLICTING_DUPLICATE'
                    ELSE s.reason_code END AS reason_code
        FROM _stg_{e} s LEFT JOIN conflicts c ON {' AND '.join(f's.{k} <=> c.{k}' for k in key)}""")

    # 3. quarantine (delete-then-insert by batch makes a retry safe)
    key_expr = " || '|' || ".join(f"coalesce(CAST(s.{k} AS STRING), '')" for k in key)
    spark.sql(f"DELETE FROM quarantine_{e} WHERE batch_id = :batch_id", args=args)
    spark.sql(f"""
        INSERT INTO quarantine_{e}
        SELECT :batch_id, s.source_row, {key_expr}, s.reason_code, to_json(struct(b.*)), current_timestamp()
        FROM _stg_{e} s JOIN bronze_{e} b ON b.batch_id = :batch_id AND b.source_row = s.source_row
        WHERE s.reason_code IS NOT NULL""", args=args)

    # 4. deterministic winner per key
    spark.sql(f"""
        CREATE OR REPLACE TABLE _winners_{e} AS
        SELECT * EXCEPT (rn) FROM (
            SELECT *, row_number() OVER (PARTITION BY {keys}
                                         ORDER BY source_updated_at DESC NULLS LAST, source_row DESC) AS rn
            FROM _stg_{e} WHERE reason_code IS NULL)
        WHERE rn = 1""")

    stats = spark.sql(f"""SELECT count(*) AS rows_in, count_if(reason_code IS NOT NULL) AS rows_quarantined
                          FROM _stg_{e}""").first()
    winners = spark.table(f"_winners_{e}").count()
    newer = "s.source_updated_at > t.source_updated_at" if s["ts"] else "s.row_hash <> t.row_hash"
    c = spark.sql(f"""
        SELECT count_if(t.{key[0]} IS NULL AND s.op = 'UPSERT') AS ins,
               count_if(t.{key[0]} IS NOT NULL AND s.op = 'UPSERT' AND {newer}) AS upd,
               count_if(t.{key[0]} IS NOT NULL AND s.op = 'DELETE' AND {newer}) AS dels
        FROM _winners_{e} s LEFT JOIN silver_{e} t ON {on}""").first()

    # 5. MERGE: update only when the incoming version is newer; deletes only for expenses
    set_clause = ", ".join(f"{col} = s.{col}" for col in cols if col not in key)
    delete_clause = f"WHEN MATCHED AND s.op = 'DELETE' AND {newer} THEN DELETE" if s.get("delete") else ""
    spark.sql(f"""
        MERGE INTO silver_{e} t
        USING _winners_{e} s ON {on}
        {delete_clause}
        WHEN MATCHED AND s.op = 'UPSERT' AND {newer} THEN UPDATE SET {set_clause},
             row_hash = s.row_hash, source_updated_at = s.source_updated_at,
             batch_id = :batch_id, loaded_at = CAST(:recorded_at AS TIMESTAMP)
        WHEN NOT MATCHED AND s.op = 'UPSERT' THEN INSERT ({', '.join(cols)}, row_hash, source_updated_at, batch_id, loaded_at)
             VALUES ({', '.join('s.' + col for col in cols)}, s.row_hash, s.source_updated_at,
                     :batch_id, CAST(:recorded_at AS TIMESTAMP))""", args=args)

    # 6. SCD Type 2 history
    if s.get("hist"):
        hon = " AND ".join(f"h.{k} = w.{k}" for k in key)
        spark.sql(f"""
            MERGE INTO silver_{e}_hist h
            USING _winners_{e} w ON {hon} AND h.is_current
            WHEN MATCHED AND w.source_updated_at > h.source_updated_at
                         AND (w.op = 'DELETE' OR w.row_hash <> h.row_hash)
            THEN UPDATE SET recorded_to = CAST(:recorded_at AS TIMESTAMP), is_current = false,
                            superseded_source_ts = w.source_updated_at""", args=args)
        spark.sql(f"""
            INSERT INTO silver_{e}_hist
            SELECT {', '.join('w.' + col for col in cols)}, w.row_hash, w.{s['hist']}, w.source_updated_at,
                   NULL, CAST(:recorded_at AS TIMESTAMP), NULL, true,
                   CASE WHEN p.{key[0]} IS NULL THEN 'INSERT' ELSE 'UPDATE' END, :batch_id
            FROM _winners_{e} w
            LEFT JOIN (SELECT DISTINCT {keys} FROM silver_{e}_hist) p ON {' AND '.join(f'p.{k} = w.{k}' for k in key)}
            WHERE w.op = 'UPSERT'
              AND NOT EXISTS (SELECT 1 FROM silver_{e}_hist h WHERE {hon} AND h.is_current)
              AND NOT EXISTS (SELECT 1 FROM silver_{e}_hist h WHERE {hon}
                              AND (h.source_updated_at >= w.source_updated_at
                                   OR h.superseded_source_ts > w.source_updated_at))""", args=args)

    result = dict(rows_in=stats.rows_in, rows_valid=stats.rows_in - stats.rows_quarantined,
                  rows_quarantined=stats.rows_quarantined,
                  rows_duplicate_dropped=stats.rows_in - stats.rows_quarantined - winners,
                  rows_inserted=c.ins, rows_updated=c.upd, rows_deleted=c.dels)
    log_run("silver", e, batch_id, **result)
    for t in (f"_stg_{e}", f"_winners_{e}"):
        spark.sql(f"DROP TABLE IF EXISTS {t}")
    return result


for e in ENTITIES:
    if not spark.catalog.tableExists(f"bronze_{e}"):
        continue
    if spark.sql(f"SELECT 1 FROM bronze_{e} WHERE batch_id = :b LIMIT 1", args={"b": batch_id}).count() == 0:
        continue
    print(e, transform_entity(e))

mark_batch(batch_id, "silver", recorded_at)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Checks that prove it worked

# COMMAND ----------

# MAGIC %sql
# MAGIC -- No duplicate business keys after MERGE (expect 0 for every row)
# MAGIC SELECT 'expenses' AS t, count(*) - count(DISTINCT claim_id) AS duplicate_keys FROM silver_expenses
# MAGIC UNION ALL SELECT 'invoice_lines', count(*) - count(DISTINCT line_id) FROM silver_invoice_lines
# MAGIC UNION ALL SELECT 'payments', count(*) - count(DISTINCT payment_id) FROM silver_payments
# MAGIC UNION ALL SELECT 'expenses_hist_current', count(*) - count(DISTINCT claim_id)
# MAGIC   FROM silver_expenses_hist WHERE is_current;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Current table and current history versions must agree (expect 0)
# MAGIC SELECT count(*) AS mismatches
# MAGIC FROM silver_expenses s
# MAGIC FULL OUTER JOIN (SELECT * FROM silver_expenses_hist WHERE is_current) h USING (claim_id)
# MAGIC WHERE NOT (s.row_hash <=> h.row_hash);
