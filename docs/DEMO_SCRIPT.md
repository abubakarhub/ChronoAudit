# 3-minute demo script

Before the demo, run `python -m src.pipeline.run all --reset` and start the dashboard with
`streamlit run app/streamlit_app.py`. Point at the "Synthetic demo data" label first.

**0:00 · Problem (20 s).** "Finance teams can report what they spent, but not what would have
happened under a different control, and old reports are hard to reproduce once records are
corrected. ChronoAudit does three things: detect leakage, rebuild past states, and backtest policy."

**0:20 · Overview (30 s).** Snapshot S002. Spend analysed, approved reimbursements, 210 review
candidates. Point to the note: rule totals are deliberately not summed, because an overcharge and a
duplicate payment can be the same money.

**0:50 · Leakage explorer (40 s).** Filter to R1 and pick a line: billed vs agreed price,
quantity, overcharge. Switch to R2b and pick one: the same bill keyed in again with a reformatted
number. "This is a review candidate, not a confirmed loss." Export CSV.

**1:30 · Time machine (40 s).** S001 vs S002 for expenses: 150 added (late arrivals), 3 removed,
15 changed, and it reconciles. Show the ₹1,000 → ₹1,500 correction (CLM00001). Then the key line:
"This runs off an SCD2 history table, not Delta time travel. Time travel loses its past after the
7-day file retention, so it can't be the audit record."

**2:10 · Policy lab (40 s).** Start from the proposed policy (cap ₹5,000, review above ₹10,000).
Travel only: read the baseline, simulated spend, modeled savings, affected claims and review flags.
Change the cap to show it updates. Type a negative cap to show validation. Save the run, then
save it again to show the same run_id (idempotent).

**2:50 · Data health (10 s).** 64 quarantined rows with reasons, reconciliation passes, no
duplicate keys, history matches current, snapshot manifest with content hashes.

## Screenshots to capture for the README / portfolio

1. Overview at S002 (all departments)
2. Leakage explorer with an R1 evidence panel open
3. Leakage explorer with an R2b evidence panel open
4. Time machine S001 → S002, expenses, showing "Reconciles"
5. Policy lab, travel only, proposed policy
6. Data health top cards + quarantine reasons
7. (Databricks) `DESCRIBE HISTORY silver_expenses` and the time-travel diff cell
