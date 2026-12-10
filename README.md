# ChronoAudit

**Enterprise policy backtesting and financial time machine.** ChronoAudit finds potential
financial leakage in synthetic company records, rebuilds what the data looked like at any
past moment, and replays a proposed expense policy against that frozen history to estimate
**modeled** (not actual) savings.

> Synthetic demo data only: no real people, firms or financial records. This is a portfolio
> project, not an EY product, and makes no claim that EY uses this design.

## Status

| Part | State |
|---|---|
| Local build (Python + DuckDB + Streamlit) | Runs end to end; **30 tests pass**; every number in [docs/RESULTS.md](docs/RESULTS.md) comes from a real run |
| Databricks notebooks (PySpark + Delta + Databricks SQL) | Written for Databricks Free Edition and mirror the local logic, but **not yet run on a live workspace** |

The local build exists because a Databricks workspace was not available while this was built.
DuckDB stands in for Databricks SQL + Delta. The table names, SQL rules and stage order are the
same, so you can prove the logic locally and then run the notebooks.

## What it does

| Module | What you get |
|---|---|
| **A. Leakage detection** | R1 price above contract · R2a exact duplicate payments · R2b fuzzy duplicates (reformatted bill numbers) · R3 no / expired / ambiguous contract. Every finding has `evidence_json` and a severity |
| **B. Time machine** | SCD Type 2 history with **business time** (`claim_date`) and **system time** (`recorded_from` / `recorded_to`). Rebuild any as-of state, diff two moments (ADDED / REMOVED / CHANGED) and reconcile totals to the paisa |
| **C. Policy lab** | Expense cap, approval threshold and negotiated discount, replayed on a frozen as-of population. Reports baseline, simulated spend, savings rate (N/A on zero baseline), affected claims and review flags. Runs are saved with their inputs and snapshot |
| **D. Reporting** | 5-page dashboard (Overview, Leakage explorer, Time machine, Policy lab, Data health) and CSV export |
| **E. Data quality** | Typed validation, quarantine with reason codes, deterministic dedup, conflicting-duplicate detection, batch log, run log and row-count reconciliation |

## Architecture

```mermaid
flowchart LR
    G["generate_data.py<br/>Faker, seed 42"] -->|"batch_1 / batch_2 CSV"| B
    G -.->|"truth_labels.csv<br/>(evaluation only)"| E
    subgraph Pipeline["Pipeline: 01 ingest, 02 transform, 03 gold, 04 snapshot_simulation"]
        B["Bronze<br/>append-only text<br/>+ batch_id, source_row"] --> S["Silver<br/>typed, validated, deduped<br/>MERGE on business key"]
        B --> Q["quarantine_*<br/>reason codes + raw row"]
        S --> H["SCD2 history<br/>silver_*_hist<br/>business + system time"]
        S --> F["Gold<br/>findings, KPIs<br/>snapshot_manifest"]
        H --> T["Time machine<br/>as-of + diff"]
        H --> P["Policy lab<br/>scenario_runs"]
        F --> E["Evaluation<br/>precision / recall"]
    end
    F --> D["Dashboard"]
    T --> D
    P --> D
    Q --> D
```

**Why a history table, not Delta time travel?** Time travel is a storage-retention feature.
By default VACUUM removes data files older than 7 days (`delta.deletedFileRetentionDuration`)
and the log keeps 30 days (`delta.logRetentionDuration`), so a "time machine" built on
`VERSION AS OF` quietly loses its past. ChronoAudit keeps SCD2 history as the system of
record and shows `VERSION AS OF` only as a secondary demo in `04_snapshot_simulation`.

## Quick start (local)

Python 3.11+ (built and tested on 3.12, Windows).

```powershell
cd chronoaudit
```
```powershell
python -m venv .venv
```
```powershell
.venv\Scripts\python -m pip install -r requirements.txt
```
```powershell
.venv\Scripts\python -m src.pipeline.run all --reset --rerun
```
```powershell
.venv\Scripts\python -m pytest
```
```powershell
.venv\Scripts\python -m streamlit run app/streamlit_app.py
```

`run all` generates the CSVs if they are missing, loads batch 1 then batch 2 through every
stage, evaluates the rules, saves the proposed policy's backtest for each snapshot, and rewrites
[docs/RESULTS.md](docs/RESULTS.md). `--rerun` runs everything a second time and checks that no
row counts change.

To start smaller (the blueprint suggests ~100 records first):
`.venv\Scripts\python -m src.generate_data --scale 0.1`.

## Results (local run, seed 42)

Taken from [docs/RESULTS.md](docs/RESULTS.md), which the pipeline regenerates on every run.

| Rule | TP | FP | FN | Precision | Recall |
|---|---:|---:|---:|---:|---:|
| R1 price above contract | 100 | 0 | 0 | 1.000 | 1.000 |
| R2a exact duplicate payment | 40 | 10 | 0 | 0.800 | 1.000 |
| R2b fuzzy duplicate payment | 30 | 0 | 0 | 1.000 | 1.000 |
| R3 no valid contract | 30 | 0 | 0 | 1.000 | 1.000 |

- **Read these carefully.** The anomalies were designed alongside the rules, so perfect recall
  shows the rules do what they claim. It does **not** show how they would perform on real ledgers.
- R2a's 10 false positives are deliberate: legitimate invoices paid in two equal installments.
  They show why duplicates are review candidates, not confirmed losses.
- Data quality: all 64 injected bad rows (50 malformed, 10 overlapping contracts, 2 conflicting
  pairs) were quarantined, and no other rows were.
- Time machine S001 → S002 (expenses): 150 added, 3 removed, 15 changed. Both expense and invoice-line totals reconcile.
- Proposed policy (cap ₹5,000, review above ₹10,000, all categories, S002): modeled savings
  ₹2,14,69,333.50 on a ₹4,34,04,221.55 baseline (49.46%), 2,303 claims affected, 1,843 review
  flags. A blanket ₹5,000 cap on training and travel claims cuts deep. In the dashboard,
  narrow it to one category to see a realistic policy.

## Repository

```
chronoaudit/
  README.md
  requirements.txt            local generator, pipeline, dashboard, tests
  pytest.ini
  data/                       generated synthetic CSVs (batch_1, batch_2, truth_labels.csv)
  src/
    config.py                 seed, rule version, batch timestamps
    generate_data.py          deterministic generator + truth labels
    policy_engine.py          Decimal policy rules + input validation (reference implementation)
    pipeline/
      ingest.py               Bronze + batch_log (01_ingest)
      transform.py            Silver, quarantine, dedup, MERGE, SCD2 (02_transform)
      gold.py                 findings, KPIs, snapshot manifest (03_gold)
      evaluate.py             precision / recall vs truth labels (only reader of truth labels)
      timemachine.py          as-of reconstruction, diff, reconciliation
      scenario.py             policy backtest + scenario_runs
      run.py                  end-to-end runner, writes docs/RESULTS.md
  sql/
    duckdb/                   staging, rule, diff and scenario SQL used locally
    databricks/               the same in Databricks SQL, plus dashboard datasets
  notebooks/                  Databricks notebooks 00 to 04 (+ _config)
  jobs/chronoaudit_job.json   Lakeflow Job: 5 chained tasks
  app/streamlit_app.py        dashboard
  tests/                      blueprint test table + full-dataset checks
  docs/                       RESULTS.md, DEMO_SCRIPT.md, INTERVIEW.md
```

## Running on Databricks Free Edition

1. Push this repo to GitHub and add it as a **Git folder** in the workspace (the notebooks read `../sql/databricks`).
2. Generate the data locally (`python -m src.generate_data`). Free Edition limits outbound internet, so don't download it inside a notebook.
3. Run `notebooks/00_setup` once. It creates the schema and a `raw` volume. Upload `data/batch_1/`, `data/batch_2/` and `data/truth_labels.csv` into the volume.
4. Run `01_ingest` → `02_transform` → `03_gold` → `04_snapshot_simulation` with `batch_id = batch_1`, then again with `batch_2`. Or import `jobs/chronoaudit_job.json` as a Lakeflow Job (edit `git_url` first) and run it once per batch.
5. Build the AI/BI dashboard from `sql/databricks/dashboard_datasets.sql` and `scenario_expense_cap.sql` (named parameters `:as_of`, `:cap`, `:approval_threshold`, `:category`). Add a text widget saying "Synthetic demo data".

Check these on your workspace first. They were not verifiable without one:
- Faker is not needed on Databricks (data is uploaded), but `levenshtein`, `try_cast`, named
  parameter markers in `spark.sql(..., args=...)` and `MERGE ... WHEN MATCHED THEN DELETE` should all
  be available on current serverless runtimes. Confirm on yours.
- Whether predictive optimization (automatic VACUUM) is on for managed tables in Free Edition.
  If it is, the time-travel demo may fail sooner, which strengthens the history-table argument.
- Delta transactions are per table, unlike DuckDB's multi-table transactions used locally. The
  notebooks therefore rely on idempotent steps: `batch_log`, `txnAppId`/`txnVersion` on Bronze
  appends, delete-then-insert by batch for quarantine, and MERGE for Silver.

## Assumptions

- One organisation, INR only, batch processing, one dataset seed (42).
- System time for each batch is its logical extract time (`_batch.json`), so as-of queries are
  reproducible. In a live feed it would be the load's commit time.
- One active contract per vendor / product / date. Overlaps are quarantined and their lines are
  reported as ambiguous exposure, never priced.
- R1 compares pre-tax unit prices with positive quantities.
- Policy backtests hold history fixed. They do not model changes in employee or supplier behaviour,
  compliance cost or future volume. The approval threshold only flags claims. The discount applies
  only to `discount_eligible` invoice lines. Procurement and reimbursement populations do not overlap.
- Money is `DECIMAL(18,2)` throughout. Totals are summed in SQL so they never become floats.

## Limitations

- Synthetic data with designed anomalies: detection metrics are not real-world evidence.
- Rules are deterministic and simple, with no ML. R2b blocks on exact vendor and amount, so a duplicate paid at a different amount is missed.
- Findings are computed per batch from current Silver. Rebuilding an old snapshot after a later
  batch is refused rather than silently computed on newer data.
- The local dashboard has no authentication. A production version needs per-department access
  control, longer retention, monitoring and a human review workflow.

## Interview prep

See [docs/INTERVIEW.md](docs/INTERVIEW.md) for the 60-second pitch (numbers from this run only)
and likely questions, and [docs/DEMO_SCRIPT.md](docs/DEMO_SCRIPT.md) for a 3-minute walkthrough.
