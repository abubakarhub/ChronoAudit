"""The test table from section 11 of the blueprint, one test per row, on a hand-built dataset."""
from __future__ import annotations

import json
from decimal import Decimal

import pytest

from src import config
from src.pipeline import ingest, scenario, timemachine, transform
from src.policy_engine import PolicyParams, PolicyValidationError, savings_rate, simulate_claim

S1 = config.BATCHES["batch_1"]["recorded_at"]
S2 = config.BATCHES["batch_2"]["recorded_at"]


def findings(con, rule_id, snapshot="S002"):
    return con.execute("""SELECT entity_id, candidate_amount, evidence_json FROM gold_findings
                          WHERE snapshot_id = ? AND rule_id = ? ORDER BY entity_id""", [snapshot, rule_id]).fetchall()


def test_overprice_fixture_flags_2000(mini):
    con, _ = mini
    rows = findings(con, "R1")
    assert [(r[0], r[1]) for r in rows] == [("L1", Decimal("2000.00"))]
    ev = json.loads(rows[0][2])
    assert ev["unit_price"] == 520 and ev["agreed_price"] == 500 and ev["qty"] == 100


def test_repeated_settlement_gives_one_duplicate_candidate(mini):
    con, _ = mini
    rows = findings(con, "R2a")
    assert [r[0] for r in rows] == ["PAY2"]          # the repeat, not the original
    assert json.loads(rows[0][2])["original_payment_id"] == "PAY1"
    # A candidate goes to review; nothing marks it as a confirmed loss.
    status = con.execute("SELECT status FROM gold_findings WHERE entity_id = 'PAY2' AND snapshot_id = 'S002'").fetchone()
    assert status == ("OPEN",)


def test_fuzzy_duplicate_with_reformatted_reference(mini):
    con, _ = mini
    rows = findings(con, "R2b")
    assert [r[0] for r in rows] == ["PAY4"]
    ev = json.loads(rows[0][2])
    assert ev["original_payment_id"] == "PAY3" and ev["match_reason"] == "NUMERIC_CORE"


def test_overlapping_contracts_quarantined_without_double_counting(mini):
    con, _ = mini
    q = con.execute("SELECT business_key, reason_code FROM quarantine_contracts ORDER BY 1").fetchall()
    assert q == [("C2", "OVERLAPPING_CONTRACT"), ("C3", "OVERLAPPING_CONTRACT")]
    assert con.execute("SELECT count(*) FROM silver_contracts WHERE product_id = 'P002'").fetchone()[0] == 0
    # L2 is not priced against either contract and appears exactly once, as ambiguous exposure.
    assert "L2" not in [r[0] for r in findings(con, "R1")]
    r3 = {r[0]: json.loads(r[2])["coverage_status"] for r in findings(con, "R3")}
    assert r3 == {"L2": "AMBIGUOUS_CONTRACT", "L3": "NO_CONTRACT"}


def test_same_batch_rerun_adds_no_silver_keys(mini):
    con, root = mini
    before = {t: con.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
              for t in ("silver_expenses", "silver_expenses_hist", "silver_invoice_lines", "silver_payments",
                        "bronze_expenses", "quarantine_expenses")}
    # 1) the batch_log guard
    ingest.ingest_batch(con, root / "batch_1")
    transform.transform_batch(con, "batch_1", S1)
    # 2) and MERGE itself: force Silver to reprocess batch 2 as if batch_log had been lost
    con.execute("DELETE FROM batch_log WHERE batch_id = 'batch_2' AND stage = 'silver'")
    transform.transform_batch(con, "batch_2", S2)
    after = {t: con.execute(f"SELECT count(*) FROM {t}").fetchone()[0] for t in before}
    assert after == before
    assert con.execute("SELECT count(*) - count(DISTINCT claim_id) FROM silver_expenses").fetchone()[0] == 0


def test_cap_8000_to_5000_models_3000_saving_if_eligible():
    assert Decimal("8000") - simulate_claim(Decimal("8000"), True, Decimal("5000")) == Decimal("3000")


def test_ineligible_claim_is_not_reduced():
    assert simulate_claim(Decimal("8000"), False, Decimal("5000")) == Decimal("8000")


def test_scenario_sql_applies_cap_only_to_eligible_claims(mini):
    con, _ = mini
    res = scenario.run_scenario(con, PolicyParams.build(5000, 10000), S1,
                                scenario.Filters(categories=("TRAVEL",)))
    # CLM1 1,000 + CLM2 8,000 (eligible, capped) + CLM3 8,000 (ineligible)
    assert (res.baseline, res.simulated, res.savings) == (Decimal("17000.00"), Decimal("14000.00"), Decimal("3000.00"))
    assert res.affected_claims == 1 and res.review_flags == 0


def test_zero_baseline_savings_rate_is_na(mini):
    con, _ = mini
    assert savings_rate(Decimal("0"), Decimal("0")) is None
    res = scenario.run_scenario(con, PolicyParams.build(5000, 10000), S1,
                                scenario.Filters(categories=("TRAINING",)))
    assert res.baseline == 0 and res.savings_rate is None


def test_historical_edit_1000_to_1500_is_changed_with_delta_500(mini):
    con, _ = mini
    d = timemachine.diff(con, "expenses", S1, S2)
    rows = d.rows.set_index("record_id")
    assert rows.loc["CLM1", "change_type"] == "CHANGED"
    assert Decimal(str(rows.loc["CLM1", "amount_delta"])) == Decimal("500")
    assert rows.loc["CLM2", "change_type"] == "REMOVED"
    assert rows.loc["CLM4", "change_type"] == "ADDED"
    assert "CLM5" not in rows.index          # conflicting duplicate never reached Silver
    assert d.reconciles


def test_conflicting_duplicates_are_quarantined(mini):
    con, _ = mini
    q = con.execute("SELECT business_key, reason_code FROM quarantine_expenses").fetchall()
    assert q == [("CLM5", "CONFLICTING_DUPLICATE")] * 2


def test_snapshot_unavailable_raises_clear_error(mini):
    con, _ = mini
    with pytest.raises(timemachine.SnapshotUnavailableError, match="earliest recorded state"):
        timemachine.diff(con, "expenses", "2025-01-01 00:00:00", S2)
    with pytest.raises(timemachine.SnapshotUnavailableError):
        scenario.run_scenario(con, PolicyParams.build(5000, 10000), "2020-01-01 00:00:00")


@pytest.mark.parametrize("cap, threshold, discount", [(-1, 10000, 0), (5000, -5, 0), (5000, 10000, 101),
                                                      ("abc", 10000, 0), (5000, 10000, "NaN")])
def test_negative_or_invalid_input_rejected(cap, threshold, discount):
    with pytest.raises(PolicyValidationError):
        PolicyParams.build(cap, threshold, discount)


def test_changed_batch_files_are_refused(mini):
    con, root = mini
    path = root / "batch_1" / "vendors.csv"
    path.write_text(path.read_text(encoding="utf-8").replace("Acme Supplies", "Acme Ltd"), encoding="utf-8")
    with pytest.raises(ingest.BatchChangedError):
        ingest.ingest_batch(con, root / "batch_1")


def test_history_keeps_both_versions_with_system_time(mini):
    con, _ = mini
    rows = con.execute("""SELECT amount, recorded_from, recorded_to, is_current FROM silver_expenses_hist
                          WHERE claim_id = 'CLM1' ORDER BY recorded_from""").fetchall()
    assert [(r[0], str(r[1]), str(r[2]) if r[2] else None, r[3]) for r in rows] == [
        (Decimal("1000.00"), S1, S2, False), (Decimal("1500.00"), S2, None, True)]
    assert timemachine.as_of_expenses(con, S1).set_index("claim_id").loc["CLM1", "amount"] == 1000
