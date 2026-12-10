"""Evaluate detection against the injected truth labels.

This is the only module that reads truth_labels. Detection SQL never touches it (a test
enforces that), so the precision and recall below are an honest measure of the rules.
Every number this produces comes from the run; nothing is hard-coded.
"""
from __future__ import annotations

from pathlib import Path

from src import config

# Which injected anomaly types each rule is meant to find.
RULE_TARGETS = {
    "R1": ("OVERPRICED_LINE",),
    "R2a": ("EXACT_DUPLICATE_PAYMENT",),
    "R2b": ("FUZZY_DUPLICATE_PAYMENT",),
    "R3": ("NO_CONTRACT", "EXPIRED_CONTRACT"),
}
# Rows each label type should send to quarantine.
DQ_ROWS_PER_LABEL = {"MALFORMED_ROW": 1, "CONFLICTING_DUPLICATE": 2, "OVERLAPPING_CONTRACT": 1}


def load_truth_labels(con, path: Path = config.DATA_DIR / "truth_labels.csv") -> None:
    con.execute(f"""
        CREATE OR REPLACE TABLE eval_truth_labels AS
        SELECT label_id, anomaly_type, source_table, source_id,
               CAST(expected_amount AS DECIMAL(18, 2)) AS expected_amount, batch_id, note
        FROM read_csv('{path.as_posix()}', header = true, all_varchar = true)""")


def evaluate(con, snapshot_id: str) -> list[dict]:
    con.execute("""CREATE TABLE IF NOT EXISTS gold_rule_evaluation (
        snapshot_id VARCHAR, rule_id VARCHAR, true_positives BIGINT, false_positives BIGINT,
        false_negatives BIGINT, precision DOUBLE, recall DOUBLE,
        expected_value DECIMAL(18, 2), detected_value_tp DECIMAL(18, 2), abs_value_error DECIMAL(18, 2))""")
    con.execute("DELETE FROM gold_rule_evaluation WHERE snapshot_id = ?", [snapshot_id])
    batches = [b for b, meta in config.BATCHES.items() if meta["snapshot_id"] <= snapshot_id]

    out = []
    for rule_id, targets in RULE_TARGETS.items():
        placeholders = ", ".join("?" * len(targets))
        bph = ", ".join("?" * len(batches))
        row = con.execute(f"""
            WITH f AS (SELECT entity_id, candidate_amount FROM gold_findings
                       WHERE snapshot_id = ? AND rule_id = ?),
                 t AS (SELECT source_id, expected_amount FROM eval_truth_labels
                       WHERE anomaly_type IN ({placeholders}) AND batch_id IN ({bph}))
            SELECT
              count(*) FILTER (WHERE f.entity_id IS NOT NULL AND t.source_id IS NOT NULL),
              count(*) FILTER (WHERE f.entity_id IS NOT NULL AND t.source_id IS NULL),
              count(*) FILTER (WHERE f.entity_id IS NULL AND t.source_id IS NOT NULL),
              coalesce(sum(t.expected_amount), 0),
              coalesce(sum(f.candidate_amount) FILTER (WHERE t.source_id IS NOT NULL), 0),
              coalesce(sum(abs(f.candidate_amount - t.expected_amount))
                       FILTER (WHERE f.entity_id IS NOT NULL AND t.source_id IS NOT NULL), 0)
            FROM f FULL OUTER JOIN t ON f.entity_id = t.source_id
        """, [snapshot_id, rule_id, *targets, *batches]).fetchone()
        tp, fp, fn, expected, detected, err = row
        precision = tp / (tp + fp) if tp + fp else None
        recall = tp / (tp + fn) if tp + fn else None
        con.execute("INSERT INTO gold_rule_evaluation VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    [snapshot_id, rule_id, tp, fp, fn, precision, recall, expected, detected, err])
        out.append({"rule_id": rule_id, "tp": tp, "fp": fp, "fn": fn, "precision": precision,
                    "recall": recall, "expected_value": expected, "detected_value_tp": detected,
                    "abs_value_error": err})
    return out


def evaluate_data_quality(con) -> list[dict]:
    """Compare quarantined rows per table with the rows the labels say should be rejected."""
    cases = " ".join(f"WHEN '{k}' THEN {v}" for k, v in DQ_ROWS_PER_LABEL.items())
    rows = con.execute(f"""
        WITH expected AS (
            SELECT source_table, sum(CASE anomaly_type {cases} END) AS expected_rows
            FROM eval_truth_labels WHERE anomaly_type IN ({', '.join(f"'{k}'" for k in DQ_ROWS_PER_LABEL)})
            GROUP BY source_table),
        actual AS (
            SELECT 'contracts' AS source_table, count(*) AS quarantined_rows FROM quarantine_contracts
            UNION ALL SELECT 'invoice_lines', count(*) FROM quarantine_invoice_lines
            UNION ALL SELECT 'payments', count(*) FROM quarantine_payments
            UNION ALL SELECT 'expenses', count(*) FROM quarantine_expenses)
        SELECT coalesce(e.source_table, a.source_table), coalesce(expected_rows, 0), coalesce(quarantined_rows, 0)
        FROM expected e FULL OUTER JOIN actual a USING (source_table) ORDER BY 1""").fetchall()
    return [{"table": t, "expected_rows": int(e), "quarantined_rows": int(q)} for t, e, q in rows]
