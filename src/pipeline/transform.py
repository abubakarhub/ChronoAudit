"""Silver: typed, validated, deduplicated current-state tables plus SCD Type 2 history.

For every entity in one batch:
  1. stage   - type and validate Bronze rows (sql/duckdb/stage_<entity>.sql); invalid rows
               get a reason_code
  2. check   - cross-row checks: overlapping contracts, conflicting duplicates
  3. quarantine - every row with a reason_code, with its raw Bronze record
  4. dedup   - one deterministic winner per business key: latest source_updated_at, then
               latest source_row as the tie-breaker; identical copies are dropped
  5. MERGE   - into silver_<entity>, only when the incoming version is newer
  6. history - for expenses and invoice lines, close the current version and open a new
               one in silver_<entity>_hist (bitemporal: business date + recorded_from/to)

The batch is marked in batch_log only after every entity succeeds, inside one transaction.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from src import config
from src.pipeline import db


@dataclass(frozen=True)
class Spec:
    entity: str
    key: tuple[str, ...]
    columns: dict[str, str]                  # silver column -> type (excluding lineage columns)
    has_ts: bool = True                      # source rows carry source_updated_at
    history_date: str | None = None          # business-date column if SCD2 history is kept
    supports_delete: bool = False

    @property
    def table(self) -> str:
        return f"silver_{self.entity}"

    @property
    def hist(self) -> str:
        return f"silver_{self.entity}_hist"

    def key_expr(self, alias: str = "") -> str:
        """Business key as one string, for quarantine reports."""
        p = f"{alias}." if alias else ""
        return " || '|' || ".join(f"coalesce({p}{k}::VARCHAR, '')" for k in self.key)


MONEY = "DECIMAL(18, 2)"
SPECS: dict[str, Spec] = {s.entity: s for s in [
    Spec("departments", ("department_id",), {"department_id": "VARCHAR", "name": "VARCHAR"}, has_ts=False),
    Spec("vendors", ("vendor_id",), {"vendor_id": "VARCHAR", "name": "VARCHAR", "status": "VARCHAR"},
         has_ts=False),
    Spec("products", ("product_id",), {"product_id": "VARCHAR", "name": "VARCHAR", "category": "VARCHAR",
                                       "list_price": MONEY}, has_ts=False),
    Spec("policies", ("policy_id", "version"), {
        "policy_id": "VARCHAR", "version": "INTEGER", "effective_date": "DATE", "cap": MONEY,
        "approval_threshold": MONEY, "discount_pct": "DECIMAL(5, 2)", "status": "VARCHAR",
        "description": "VARCHAR"}, has_ts=False),
    Spec("contracts", ("contract_id",), {
        "contract_id": "VARCHAR", "vendor_id": "VARCHAR", "product_id": "VARCHAR", "start_date": "DATE",
        "end_date": "DATE", "agreed_price": MONEY, "currency": "VARCHAR"}, has_ts=False),
    Spec("invoice_lines", ("line_id",), {
        "line_id": "VARCHAR", "invoice_id": "VARCHAR", "vendor_id": "VARCHAR", "product_id": "VARCHAR",
        "department_id": "VARCHAR", "invoice_date": "DATE", "qty": "INTEGER", "unit_price": MONEY,
        "currency": "VARCHAR", "discount_eligible": "BOOLEAN"}, history_date="invoice_date"),
    Spec("payments", ("payment_id",), {
        "payment_id": "VARCHAR", "invoice_id": "VARCHAR", "vendor_id": "VARCHAR", "amount": MONEY,
        "paid_at": "TIMESTAMP", "reference": "VARCHAR", "status": "VARCHAR"}),
    Spec("expenses", ("claim_id",), {
        "claim_id": "VARCHAR", "employee_id": "VARCHAR", "department_id": "VARCHAR", "category": "VARCHAR",
        "claim_date": "DATE", "amount": MONEY, "eligible": "BOOLEAN", "status": "VARCHAR"},
        history_date="claim_date", supports_delete=True),
]}


def _row_hash(spec: Spec, alias: str = "") -> str:
    p = f"{alias}." if alias else ""
    parts = ", ".join(f"coalesce({p}{c}::VARCHAR, '<null>')" for c in spec.columns)
    return f"md5(concat_ws('|', {parts}))"


def ensure_tables(con) -> None:
    """Create every Silver, history and quarantine table up front, so FK checks and the
    dashboard work even before an entity has received any rows."""
    for spec in SPECS.values():
        cols = ", ".join(f"{c} {t}" for c, t in spec.columns.items())
        con.execute(f"""CREATE TABLE IF NOT EXISTS {spec.table} (
            {cols}, row_hash VARCHAR, source_updated_at TIMESTAMP, batch_id VARCHAR, loaded_at TIMESTAMP)""")
        con.execute(f"""CREATE TABLE IF NOT EXISTS quarantine_{spec.entity} (
            batch_id VARCHAR, source_row BIGINT, business_key VARCHAR, reason_code VARCHAR,
            raw_record VARCHAR, quarantined_at TIMESTAMP)""")
        if spec.history_date:
            con.execute(f"""CREATE TABLE IF NOT EXISTS {spec.hist} (
                {cols}, row_hash VARCHAR,
                business_effective_date DATE,      -- business time: when it happened
                source_updated_at TIMESTAMP,       -- when the source system last changed it
                superseded_source_ts TIMESTAMP,    -- source time of the change that closed this version
                recorded_from TIMESTAMP,           -- system time: when the platform learned this version
                recorded_to TIMESTAMP,             -- system time: when it was replaced (NULL = current)
                is_current BOOLEAN,
                version_op VARCHAR,                -- INSERT or UPDATE
                batch_id VARCHAR)""")


def transform_batch(con, batch_id: str, recorded_at: str) -> dict:
    ensure_tables(con)
    if db.batch_done(con, batch_id, "silver"):
        print(f"  silver: {batch_id} already processed, skipped (idempotent rerun)")
        return {"batch_id": batch_id, "skipped": True}

    results = {}
    with db.transaction(con):
        for entity in config.ENTITIES:
            if not db.table_exists(con, f"bronze_{entity}"):
                continue
            n = con.execute(f"SELECT count(*) FROM bronze_{entity} WHERE batch_id = ?", [batch_id]).fetchone()[0]
            if n == 0:
                continue
            results[entity] = _transform_entity(con, SPECS[entity], batch_id, recorded_at)
        db.mark_batch(con, batch_id, "silver", recorded_at)
    for entity, r in results.items():
        print(f"  silver: {entity:<13} in={r['rows_in']:>6} valid={r['rows_valid']:>6} "
              f"quarantined={r['rows_quarantined']:>3} dup_dropped={r['rows_duplicate_dropped']:>2} "
              f"ins={r['rows_inserted']:>6} upd={r['rows_updated']:>3} del={r['rows_deleted']:>2}")
    return {"batch_id": batch_id, "skipped": False, "entities": results}


def _transform_entity(con, spec: Spec, batch_id: str, recorded_at: str) -> dict:
    started = datetime.now()
    e = spec.entity
    stage_sql = (config.SQL_DIR / f"stage_{e}.sql").read_text(encoding="utf-8").rstrip().rstrip(";")
    con.execute(f"CREATE OR REPLACE TEMP TABLE stg AS {stage_sql}", {"batch_id": batch_id})
    con.execute("ALTER TABLE stg ADD COLUMN row_hash VARCHAR")
    con.execute(f"UPDATE stg SET row_hash = {_row_hash(spec)}")
    rows_in = con.execute("SELECT count(*) FROM stg").fetchone()[0]

    if e == "contracts":
        # One active contract per vendor/product/currency/date. Overlaps make the agreed
        # price ambiguous, so both sides go to quarantine instead of guessing.
        con.execute("""
            UPDATE stg SET reason_code = 'OVERLAPPING_CONTRACT'
            WHERE reason_code IS NULL AND EXISTS (
                SELECT 1 FROM (
                    SELECT contract_id, vendor_id, product_id, currency, start_date, end_date
                    FROM stg WHERE reason_code IS NULL
                    UNION ALL
                    SELECT contract_id, vendor_id, product_id, currency, start_date, end_date
                    FROM silver_contracts
                ) o
                WHERE o.vendor_id = stg.vendor_id AND o.product_id = stg.product_id
                  AND o.currency = stg.currency AND o.contract_id <> stg.contract_id
                  AND o.start_date <= stg.end_date AND stg.start_date <= o.end_date)""")

    # Same key, same latest source_updated_at, different content: no safe winner.
    key_cols = ", ".join(spec.key)
    con.execute(f"""
        UPDATE stg SET reason_code = 'CONFLICTING_DUPLICATE'
        WHERE reason_code IS NULL AND ({key_cols}) IN (
            SELECT ({key_cols}) FROM (
                SELECT {key_cols}, row_hash, op, source_updated_at,
                       max(source_updated_at) OVER (PARTITION BY {key_cols}) AS latest_ts
                FROM stg WHERE reason_code IS NULL
            )
            WHERE source_updated_at IS NOT DISTINCT FROM latest_ts
            GROUP BY {key_cols}
            HAVING count(DISTINCT row_hash || op) > 1)""")

    # Quarantine: delete-then-insert by batch keeps a retried batch from doubling rows.
    con.execute(f"DELETE FROM quarantine_{e} WHERE batch_id = ?", [batch_id])
    con.execute(f"""
        INSERT INTO quarantine_{e}
        SELECT ?, s.source_row, {spec.key_expr('s')}, s.reason_code,
               to_json(b)::VARCHAR, now()::TIMESTAMP
        FROM stg s JOIN bronze_{e} b ON b.batch_id = ? AND b.source_row = s.source_row
        WHERE s.reason_code IS NOT NULL""", [batch_id, batch_id])
    quarantined = con.execute("SELECT count(*) FROM stg WHERE reason_code IS NOT NULL").fetchone()[0]

    # Deterministic winner per key: newest source time, then the last row in the file.
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE winners AS
        SELECT * EXCLUDE (rn) FROM (
            SELECT *, row_number() OVER (
                PARTITION BY {key_cols} ORDER BY source_updated_at DESC NULLS LAST, source_row DESC) AS rn
            FROM stg WHERE reason_code IS NULL)
        WHERE rn = 1""")
    valid = rows_in - quarantined
    winners = con.execute("SELECT count(*) FROM winners").fetchone()[0]

    on = " AND ".join(f"t.{k} = s.{k}" for k in spec.key)
    newer = "s.source_updated_at > t.source_updated_at" if spec.has_ts else "s.row_hash <> t.row_hash"
    counts = con.execute(f"""
        SELECT
          count(*) FILTER (WHERE t.{spec.key[0]} IS NULL AND s.op = 'UPSERT'),
          count(*) FILTER (WHERE t.{spec.key[0]} IS NOT NULL AND s.op = 'UPSERT' AND {newer}),
          count(*) FILTER (WHERE t.{spec.key[0]} IS NOT NULL AND s.op = 'DELETE' AND {newer})
        FROM winners s LEFT JOIN {spec.table} t ON {on}""").fetchone()

    cols = list(spec.columns)
    set_clause = ", ".join(f"{c} = s.{c}" for c in cols if c not in spec.key)
    lineage = "row_hash = s.row_hash, source_updated_at = s.source_updated_at, batch_id = ?, loaded_at = ?"
    delete_clause = f"WHEN MATCHED AND s.op = 'DELETE' AND {newer} THEN DELETE" if spec.supports_delete else ""
    con.execute(f"""
        MERGE INTO {spec.table} t
        USING winners s ON {on}
        {delete_clause}
        WHEN MATCHED AND s.op = 'UPSERT' AND {newer} THEN UPDATE SET {set_clause}, {lineage}
        WHEN NOT MATCHED AND s.op = 'UPSERT' THEN
            INSERT ({', '.join(cols)}, row_hash, source_updated_at, batch_id, loaded_at)
            VALUES ({', '.join('s.' + c for c in cols)}, s.row_hash, s.source_updated_at, ?, ?)
    """, [batch_id, recorded_at, batch_id, recorded_at])

    if spec.history_date:
        _maintain_history(con, spec, batch_id, recorded_at)

    result = {"rows_in": rows_in, "rows_valid": valid, "rows_quarantined": quarantined,
              "rows_duplicate_dropped": valid - winners, "rows_inserted": counts[0],
              "rows_updated": counts[1], "rows_deleted": counts[2]}
    db.log_run(con, stage="silver", entity=e, batch_id=batch_id, started_at=started, **result)
    return result


def _maintain_history(con, spec: Spec, batch_id: str, recorded_at: str) -> None:
    """SCD Type 2. Each version is valid in system time [recorded_from, recorded_to).
    This table, not Delta time travel, is the system of record for as-of questions."""
    on = " AND ".join(f"h.{k} = w.{k}" for k in spec.key)
    cols = list(spec.columns)

    # 1. Close the current version when a newer change or a delete arrives.
    con.execute(f"""
        UPDATE {spec.hist} h
        SET recorded_to = ?, is_current = false, superseded_source_ts = w.source_updated_at
        FROM winners w
        WHERE {on} AND h.is_current
          AND w.source_updated_at > h.source_updated_at
          AND (w.op = 'DELETE' OR w.row_hash <> h.row_hash)""", [recorded_at])

    # 2. Open a version for upserts that now have no current row (new keys, or the ones just
    #    closed), unless the history already holds an equal or newer source version.
    con.execute(f"""
        INSERT INTO {spec.hist}
        SELECT {', '.join('w.' + c for c in cols)}, w.row_hash, w.{spec.history_date}, w.source_updated_at,
               NULL, ?::TIMESTAMP, NULL, true,
               CASE WHEN EXISTS (SELECT 1 FROM {spec.hist} h WHERE {on}) THEN 'UPDATE' ELSE 'INSERT' END,
               ?
        FROM winners w
        WHERE w.op = 'UPSERT'
          AND NOT EXISTS (SELECT 1 FROM {spec.hist} h WHERE {on} AND h.is_current)
          AND NOT EXISTS (SELECT 1 FROM {spec.hist} h WHERE {on}
                          AND (h.source_updated_at >= w.source_updated_at
                               OR h.superseded_source_ts > w.source_updated_at))""", [recorded_at, batch_id])
