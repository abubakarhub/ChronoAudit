"""Checks on the full seed-42 dataset: generator, data quality, rules, reproducibility."""
from __future__ import annotations

import csv
import hashlib
import re
from collections import Counter
from decimal import Decimal

from src import config
from src.generate_data import write_dataset
from src.pipeline import evaluate, gold, scenario, timemachine
from src.policy_engine import PolicyParams, simulate_claims

S2 = config.BATCHES["batch_2"]["recorded_at"]


def test_generator_produces_blueprint_sizes(full):
    _, data_dir = full
    sizes = {}
    for p in sorted((data_dir / "batch_1").glob("*.csv")):
        with p.open(encoding="utf-8") as f:
            sizes[p.stem] = sum(1 for _ in f) - 1
    assert sizes == {"contracts": 500, "departments": 20, "expenses": 5000, "invoice_lines": 10000,
                     "payments": 8000, "policies": 3, "products": 60, "vendors": 100}
    with (data_dir / "truth_labels.csv").open(encoding="utf-8") as f:
        labels = Counter(r["anomaly_type"] for r in csv.DictReader(f))
    assert labels["OVERPRICED_LINE"] == 100 and labels["EXACT_DUPLICATE_PAYMENT"] == 40
    assert labels["FUZZY_DUPLICATE_PAYMENT"] == 30 and labels["MALFORMED_ROW"] == 50
    assert labels["NO_CONTRACT"] + labels["EXPIRED_CONTRACT"] == 30
    assert labels["HISTORICAL_CORRECTION"] == 20


def test_generator_is_deterministic(tmp_path):
    def digest(d):
        return {p.relative_to(d).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(d.rglob("*.csv"))}
    write_dataset(tmp_path / "a", seed=42, scale=0.1)
    write_dataset(tmp_path / "b", seed=42, scale=0.1)
    write_dataset(tmp_path / "c", seed=7, scale=0.1)
    assert digest(tmp_path / "a") == digest(tmp_path / "b")
    assert digest(tmp_path / "a") != digest(tmp_path / "c")


def test_quarantine_matches_injected_bad_rows(full):
    con, _ = full
    for row in evaluate.evaluate_data_quality(con):
        assert row["expected_rows"] == row["quarantined_rows"], row


def test_every_injected_anomaly_is_found(full):
    """Recall on rules written alongside the injection design: proves the rules do what they claim,
    not how they would do on real data."""
    con, _ = full
    for r in con.execute("SELECT rule_id, false_negatives, abs_value_error FROM gold_rule_evaluation").fetchall():
        assert r[1] == 0, f"{r[0]} missed injected anomalies"
        assert r[2] == 0, f"{r[0]} amounts differ from expected"


def test_exact_duplicate_false_positives_are_only_equal_installments(full):
    con, _ = full
    fps = con.execute("""
        SELECT f.evidence_json FROM gold_findings f
        WHERE f.snapshot_id = 'S002' AND f.rule_id = 'R2a'
          AND f.entity_id NOT IN (SELECT source_id FROM eval_truth_labels WHERE anomaly_type = 'EXACT_DUPLICATE_PAYMENT')
    """).fetchall()
    assert fps, "expected the legitimate equal installments to show up as review candidates"
    for (ev,) in fps:
        assert re.search(r'"candidate_reference":"[^"]+/2"', ev), ev   # second installment of a split


def test_detection_sql_never_reads_truth_labels():
    detection = [config.SQL_DIR / f for _, f in gold.RULES.values()]
    detection += list(config.SQL_DIR.glob("stage_*.sql"))
    detection += list((config.ROOT / "sql" / "databricks").glob("*.sql"))
    for path in detection:
        assert "truth" not in path.read_text(encoding="utf-8").lower(), path
    for module in ("gold.py", "transform.py", "ingest.py", "scenario.py", "timemachine.py"):
        assert "truth" not in (config.ROOT / "src" / "pipeline" / module).read_text(encoding="utf-8").lower(), module


def test_scenario_sql_matches_python_reference(full):
    con, _ = full
    params = PolicyParams.build("5000", "10000")
    res = scenario.run_scenario(con, params, S2)
    pop = timemachine.as_of_expenses(con, S2)
    approved = con.execute("""SELECT amount, eligible FROM silver_expenses_hist
                              WHERE recorded_from <= ? AND (recorded_to > ? OR recorded_to IS NULL)
                                AND status = 'APPROVED'""", [S2, S2]).fetchall()
    ref = simulate_claims(approved, params)
    assert len(pop) > 0
    assert (res.claims, res.baseline, res.simulated, res.affected_claims, res.review_flags) == \
           (ref.claims, ref.baseline, ref.simulated, ref.affected_claims, ref.review_flags)
    assert res.savings_rate == ref.savings_rate


def test_time_machine_reconciles_and_matches_labels(full):
    con, _ = full
    d = timemachine.diff(con, "expenses", config.BATCHES["batch_1"]["recorded_at"], S2)
    assert d.reconciles
    corrected = set(con.execute("""SELECT source_id FROM eval_truth_labels
                                   WHERE anomaly_type = 'HISTORICAL_CORRECTION' AND source_table = 'expenses'""").fetchall())
    changed = set(d.rows[d.rows.change_type == "CHANGED"].record_id)
    assert changed == {c for (c,) in corrected}
    deleted = {c for (c,) in con.execute("SELECT source_id FROM eval_truth_labels WHERE anomaly_type = 'RECORD_DELETED'").fetchall()}
    assert set(d.rows[d.rows.change_type == "REMOVED"].record_id) == deleted


def test_current_tables_agree_with_history(full):
    con, _ = full
    for table, key in (("expenses", "claim_id"), ("invoice_lines", "line_id")):
        n = con.execute(f"""SELECT count(*) FROM silver_{table} s
                            FULL OUTER JOIN (SELECT * FROM silver_{table}_hist WHERE is_current) h USING ({key})
                            WHERE s.row_hash IS DISTINCT FROM h.row_hash""").fetchone()[0]
        assert n == 0, table


def test_snapshot_manifest_is_reproducible(full):
    con, _ = full
    rows = con.execute("""SELECT table_name, content_hash FROM snapshot_manifest
                          WHERE snapshot_id = 'S002' ORDER BY table_name""").fetchall()
    recomputed = [(t, con.execute(f"SELECT md5(coalesce(string_agg(row_hash, '' ORDER BY row_hash), '')) FROM {t}")
                   .fetchone()[0]) for t, _ in rows]
    assert rows == recomputed


def test_money_columns_are_decimal(full):
    con, _ = full
    types = dict(con.execute("""SELECT table_name || '.' || column_name, data_type FROM information_schema.columns
                                WHERE column_name IN ('amount', 'unit_price', 'agreed_price', 'candidate_amount',
                                                      'baseline', 'simulated', 'savings')
                                  -- Bronze keeps raw text on purpose so malformed values reach quarantine.
                                  AND table_name NOT LIKE 'bronze_%'""").fetchall())
    assert types and all(t.startswith("DECIMAL") for t in types.values()), types
    res = scenario.run_scenario(con, PolicyParams.build(5000, 10000, 3), S2)
    assert isinstance(res.baseline, Decimal) and isinstance(res.procurement["savings"], Decimal)
