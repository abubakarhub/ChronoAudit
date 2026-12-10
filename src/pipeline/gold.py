"""Gold: evidence-level leakage findings, KPI summary and the snapshot manifest.

Findings are computed from the Silver state right after a batch, and stamped with that
batch's snapshot_id. Category totals stay separate: an overcharged line (R1) and a
duplicate payment of the same invoice (R2a) can overlap, so they are never summed blindly.
"""
from __future__ import annotations

from datetime import datetime

from src import config
from src.pipeline import db

RULES = {
    "R1": ("Invoice price above contract", "rule_r1_overprice.sql"),
    "R2a": ("Exact duplicate payment", "rule_r2a_exact_duplicates.sql"),
    "R2b": ("Fuzzy duplicate payment", "rule_r2b_fuzzy_duplicates.sql"),
    "R3": ("No valid contract", "rule_r3_contract_coverage.sql"),
}

SEVERITY_SQL = f"""
    CASE
      WHEN rule_id IN ('R1', 'R2a') AND candidate_amount >= {config.SEVERITY_HIGH}   THEN 'HIGH'
      WHEN rule_id = 'R1'           AND candidate_amount >= {config.SEVERITY_MEDIUM} THEN 'MEDIUM'
      WHEN rule_id = 'R2a'                                                           THEN 'MEDIUM'
      WHEN rule_id IN ('R2b', 'R3') AND candidate_amount >= {config.SEVERITY_HIGH}   THEN 'MEDIUM'
      ELSE 'LOW'
    END"""

SNAPSHOT_TABLES = ["silver_departments", "silver_vendors", "silver_products", "silver_policies",
                   "silver_contracts", "silver_invoice_lines", "silver_invoice_lines_hist",
                   "silver_payments", "silver_expenses", "silver_expenses_hist"]


class SnapshotOrderError(RuntimeError):
    pass


def ensure_tables(con) -> None:
    con.execute("""CREATE TABLE IF NOT EXISTS gold_findings (
        finding_id VARCHAR, snapshot_id VARCHAR, rule_id VARCHAR, rule_name VARCHAR, rule_version VARCHAR,
        entity_type VARCHAR, entity_id VARCHAR, vendor_id VARCHAR, department_id VARCHAR,
        candidate_amount DECIMAL(18, 2), severity VARCHAR, evidence_json VARCHAR, status VARCHAR,
        detected_at TIMESTAMP)""")
    con.execute("""CREATE TABLE IF NOT EXISTS gold_kpi_summary (
        snapshot_id VARCHAR, as_of TIMESTAMP, rule_version VARCHAR,
        procurement_spend DECIMAL(18, 2), invoice_lines BIGINT,
        payments_settled DECIMAL(18, 2), payments BIGINT,
        reimbursement_approved DECIMAL(18, 2), expense_claims BIGINT,
        r1_count BIGINT, r1_amount DECIMAL(18, 2), r2a_count BIGINT, r2a_amount DECIMAL(18, 2),
        r2b_count BIGINT, r2b_amount DECIMAL(18, 2), r3_count BIGINT, r3_exposure DECIMAL(18, 2),
        quarantined_rows BIGINT, computed_at TIMESTAMP)""")
    con.execute("""CREATE TABLE IF NOT EXISTS snapshot_manifest (
        snapshot_id VARCHAR, table_name VARCHAR, as_of TIMESTAMP, batch_id VARCHAR,
        row_count BIGINT, content_hash VARCHAR,
        delta_version BIGINT,            -- filled on Databricks; NULL in the local DuckDB build
        rule_version VARCHAR, code_commit VARCHAR, seed INTEGER, captured_at TIMESTAMP)""")


def build_gold(con, batch_id: str, seed: int = config.SEED) -> dict:
    ensure_tables(con)
    snapshot_id = config.BATCHES[batch_id]["snapshot_id"]
    as_of = config.BATCHES[batch_id]["recorded_at"]
    if db.batch_done(con, batch_id, "gold"):
        print(f"  gold:   {snapshot_id} already built, skipped (idempotent rerun)")
        return {"snapshot_id": snapshot_id, "skipped": True}
    # Findings describe Silver as it stood right after this batch. If a later batch is already
    # in Silver, that state is gone, and computing now would mislabel newer data as old.
    later = [b for b in config.BATCHES if b > batch_id and db.batch_done(con, b, "silver")]
    if later:
        raise SnapshotOrderError(f"Cannot build {snapshot_id}: Silver already includes {later}. "
                                 "Rebuild from scratch with `python -m src.pipeline.run all --reset`.")

    started = datetime.now()
    with db.transaction(con):
        con.execute("DELETE FROM gold_findings WHERE snapshot_id = ?", [snapshot_id])
        for rule_id, (name, sql_file) in RULES.items():
            rule_sql = db.read_sql(sql_file).rstrip().rstrip(";")
            con.execute(f"""
                INSERT INTO gold_findings
                SELECT 'F-' || substr(md5(rule_id || '|' || entity_id), 1, 12), ?, rule_id, ?, ?,
                       entity_type, entity_id, vendor_id, department_id, candidate_amount,
                       {SEVERITY_SQL}, evidence_json, 'OPEN', ?::TIMESTAMP
                FROM ({rule_sql})""", [snapshot_id, name, config.RULE_VERSION, as_of])

        con.execute("DELETE FROM gold_kpi_summary WHERE snapshot_id = ?", [snapshot_id])
        con.execute("""
            INSERT INTO gold_kpi_summary
            WITH f AS (
                SELECT rule_id, count(*) AS n, sum(candidate_amount) AS amt
                FROM gold_findings WHERE snapshot_id = $snap GROUP BY rule_id)
            SELECT $snap, $as_of::TIMESTAMP, $rv,
                   (SELECT sum(qty * unit_price) FROM silver_invoice_lines),
                   (SELECT count(*) FROM silver_invoice_lines),
                   (SELECT sum(amount) FROM silver_payments WHERE status = 'SETTLED'),
                   (SELECT count(*) FROM silver_payments),
                   (SELECT sum(amount) FROM silver_expenses WHERE status = 'APPROVED'),
                   (SELECT count(*) FROM silver_expenses),
                   coalesce((SELECT n FROM f WHERE rule_id = 'R1'), 0),
                   coalesce((SELECT amt FROM f WHERE rule_id = 'R1'), 0),
                   coalesce((SELECT n FROM f WHERE rule_id = 'R2a'), 0),
                   coalesce((SELECT amt FROM f WHERE rule_id = 'R2a'), 0),
                   coalesce((SELECT n FROM f WHERE rule_id = 'R2b'), 0),
                   coalesce((SELECT amt FROM f WHERE rule_id = 'R2b'), 0),
                   coalesce((SELECT n FROM f WHERE rule_id = 'R3'), 0),
                   coalesce((SELECT amt FROM f WHERE rule_id = 'R3'), 0),
                   (SELECT (SELECT count(*) FROM quarantine_contracts) + (SELECT count(*) FROM quarantine_invoice_lines)
                         + (SELECT count(*) FROM quarantine_payments) + (SELECT count(*) FROM quarantine_expenses)
                         + (SELECT count(*) FROM quarantine_departments) + (SELECT count(*) FROM quarantine_vendors)
                         + (SELECT count(*) FROM quarantine_products) + (SELECT count(*) FROM quarantine_policies)),
                   now()::TIMESTAMP
        """, {"snap": snapshot_id, "as_of": as_of, "rv": config.RULE_VERSION})

        capture_snapshot(con, snapshot_id, as_of, batch_id, seed)
        db.mark_batch(con, batch_id, "gold", as_of)
        n = con.execute("SELECT count(*) FROM gold_findings WHERE snapshot_id = ?", [snapshot_id]).fetchone()[0]
        db.log_run(con, stage="gold", entity="gold_findings", batch_id=batch_id, rows_in=n, rows_inserted=n,
                   started_at=started)

    by_rule = con.execute("""SELECT rule_id, count(*), sum(candidate_amount) FROM gold_findings
                             WHERE snapshot_id = ? GROUP BY 1 ORDER BY 1""", [snapshot_id]).fetchall()
    print(f"  gold:   {snapshot_id} findings " + ", ".join(f"{r}={c} (INR {a:,.2f})" for r, c, a in by_rule))
    return {"snapshot_id": snapshot_id, "skipped": False, "by_rule": by_rule}


def capture_snapshot(con, snapshot_id: str, as_of: str, batch_id: str, seed: int) -> None:
    """Bind table contents, rule version, code commit and seed to one snapshot id. The
    content hash lets a later run prove it read exactly the same rows."""
    commit = db.code_commit()
    con.execute("DELETE FROM snapshot_manifest WHERE snapshot_id = ?", [snapshot_id])
    for table in SNAPSHOT_TABLES:
        con.execute(f"""
            INSERT INTO snapshot_manifest
            SELECT ?, ?, ?::TIMESTAMP, ?, count(*),
                   md5(coalesce(string_agg(row_hash, '' ORDER BY row_hash), '')),
                   NULL, ?, ?, ?, now()::TIMESTAMP
            FROM {table}""", [snapshot_id, table, as_of, batch_id, config.RULE_VERSION, commit, seed])

