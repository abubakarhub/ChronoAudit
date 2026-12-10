# Interview preparation

## 60-second pitch

> ChronoAudit is a financial policy backtesting project. I generate a synthetic company with
> 10,000 invoice lines, 8,000 payments and 5,000 expense claims, with known problems planted in
> it. A medallion pipeline cleans the data: Bronze keeps raw text, Silver validates, deduplicates
> and MERGEs on business keys, and quarantines 64 bad rows with reason codes. Four SQL rules then
> flag overcharges against contracts, exact and fuzzy duplicate payments, and uncontracted spend,
> each with evidence. Every expense and invoice line keeps SCD Type 2 history with business time
> and system time, so I can rebuild what we knew on any date and reconcile the change to the
> paisa. On top of that, a policy lab replays a proposed expense cap on a frozen historical
> population and reports modeled savings, affected claims and review workload. I built and
> tested it locally on DuckDB with 30 tests, and wrote the same pipeline as Databricks notebooks
> with Delta MERGE. I'm careful to call the savings modeled, not real.

Only quote numbers from [RESULTS.md](RESULTS.md) or your own Databricks run.

## Likely questions

| Question | Answer direction |
|---|---|
| Why Databricks? | One platform for notebooks, Spark transformations, SQL analytics, Delta tables, jobs and dashboards. |
| Why PySpark instead of Pandas? | Spark distributes work across a cluster. Pandas is fine for the small local generator, but not for ledgers with millions of rows. |
| What is the medallion architecture? | Bronze = raw, append-only, with lineage. Silver = typed, validated, deduplicated, conformed. Gold = business-ready findings and KPIs. |
| How do you detect duplicates? | R2a: `ROW_NUMBER()` over (invoice, vendor, amount) ordered by paid time; rows after the first are candidates. R2b: normalise the reference, block on vendor + amount + 30-day window, then match on the numeric core or edit distance ≤ 2. |
| Why are 10 of your exact duplicates false positives? | They are equal two-part installments, which are legitimate. That's why findings are review candidates with evidence, not confirmed losses. |
| What is Delta time travel? | Querying an earlier table version with `VERSION AS OF`. It only works while the data files and log are retained. |
| Why not rely on time travel for history? | Defaults are 7 days of data files and 30 days of log, and VACUUM removes old files. An audit needs durable history, so I keep SCD2 tables and use time travel only for short-term checks. |
| Business time vs system time? | Business time is when the expense happened (`claim_date`). System time is when the platform learned of it (`recorded_from`). A late-arriving claim has an old business date and a new system time. |
| How do you know a rerun is safe? | `batch_log` skips completed stages and refuses changed files. Delta idempotent writes (`txnAppId` + `txnVersion`) protect Bronze appends. MERGE only applies newer versions. A test deletes the batch log, reprocesses the batch and asserts that key counts don't change. |
| How do you pick a winner among duplicates in one batch? | Latest `source_updated_at`, then latest row in the file as the tie-breaker. If two different rows share the same latest timestamp, there's no safe winner, so both go to quarantine as `CONFLICTING_DUPLICATE`. |
| Are PK/FK constraints enforced? | Not on Databricks. They're informational. I enforce keys explicitly in the stage queries and quarantine orphans with reason codes. |
| How do you prevent data leakage in evaluation? | `truth_labels` is loaded only by the evaluation step. A test fails if any detection SQL or pipeline module mentions it. Snapshots are pinned. |
| What is your business impact? | Measured detection on synthetic data, plus modeled savings under stated assumptions. Never actual savings. |
| Why is your recall 1.0? | The rules were written knowing how the anomalies were injected, so it proves correctness, not real-world performance. On real data I'd expect R2b to produce more false positives. |
| Why no ML? | Financial controls need explainable, deterministic rules. ML could later prioritise the review queue. |
| What changes in production? | Real CDC feeds, Unity Catalog permissions per department, longer retention, monitoring and alerting, a human review workflow, and governance sign-off. |
| Why DuckDB locally? | It let me run and test the full logic without a workspace, using the same table names and nearly the same SQL. One real difference: DuckDB transactions span tables, but Delta's are per table, so the notebooks rely on idempotent steps instead. |
