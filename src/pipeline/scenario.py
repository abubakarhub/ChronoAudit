"""Policy lab: backtest a proposed policy on a frozen historical population.

Holds historical transactions fixed. It does not model employee response, supplier
negotiation success, compliance costs or future volumes, so results are MODELED savings.
Every saved run stores its inputs, the as-of time and the snapshot it is tied to; source
data is never modified.
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal

import pandas as pd

from src import config
from src.pipeline import db
from src.pipeline.timemachine import check_available
from src.policy_engine import PolicyParams, savings_rate


@dataclass(frozen=True)
class Filters:
    date_from: date = date(2025, 1, 1)
    date_to: date = date(2025, 12, 31)
    categories: tuple[str, ...] = ()       # empty = all categories
    departments: tuple[str, ...] = ()      # empty = all departments

    def to_json_dict(self) -> dict:
        return {"date_from": self.date_from.isoformat(), "date_to": self.date_to.isoformat(),
                "categories": list(self.categories), "departments": list(self.departments)}


@dataclass
class ScenarioResult:
    params: PolicyParams
    filters: Filters
    as_of: datetime
    snapshot_id: str
    by_department: pd.DataFrame
    claims: int
    baseline: Decimal
    simulated: Decimal
    affected_claims: int
    review_flags: int
    procurement: dict = field(default_factory=dict)

    @property
    def savings(self) -> Decimal:
        return self.baseline - self.simulated

    @property
    def savings_rate(self) -> Decimal | None:
        return savings_rate(self.baseline, self.simulated)

    @property
    def run_id(self) -> str:
        """Same inputs, same as-of, same rules -> same id, so saving twice is a no-op."""
        key = json.dumps({"p": self.params.to_json_dict(), "f": self.filters.to_json_dict(),
                          "as_of": self.as_of.isoformat(), "rules": config.RULE_VERSION}, sort_keys=True)
        return "RUN-" + hashlib.sha1(key.encode()).hexdigest()[:10]


def snapshot_for(con, as_of: datetime) -> str:
    """The latest captured snapshot at or before as_of, or ADHOC between snapshots."""
    if not db.table_exists(con, "snapshot_manifest"):
        return "ADHOC"
    row = con.execute("""SELECT snapshot_id, max(as_of) FROM snapshot_manifest
                         WHERE as_of <= ? GROUP BY 1 ORDER BY 2 DESC LIMIT 1""", [as_of]).fetchone()
    if not row:
        return "ADHOC"
    return row[0] if row[1] == as_of else f"ADHOC-after-{row[0]}"


def run_scenario(con, params: PolicyParams, as_of, filters: Filters = Filters()) -> ScenarioResult:
    as_of = check_available(con, "expenses", as_of)
    p = {"as_of": as_of, "cap": params.cap, "approval_threshold": params.approval_threshold,
         "date_from": filters.date_from, "date_to": filters.date_to,
         "categories": list(filters.categories), "departments": list(filters.departments)}
    sql = db.read_sql("scenario_expense_cap.sql").rstrip().rstrip(";")
    by_dept = con.execute(sql, p).df()  # for display only
    # Totals are summed in SQL so they stay DECIMAL; a DataFrame would turn them into floats.
    claims, baseline, simulated, affected, flags = con.execute(f"""
        SELECT coalesce(sum(claims), 0), coalesce(sum(baseline), 0), coalesce(sum(simulated), 0),
               coalesce(sum(affected_claims), 0), coalesce(sum(review_flags), 0)
        FROM ({sql})""", p).fetchone()
    proc = con.execute(db.read_sql("scenario_discount.sql"), {
        "as_of": as_of, "discount_pct": params.discount_pct, "date_from": filters.date_from,
        "date_to": filters.date_to, "departments": list(filters.departments)}).fetchone()
    procurement = {"lines": proc[0], "eligible_lines": proc[1], "baseline": proc[2], "simulated": proc[3],
                   "savings": proc[2] - proc[3]}
    return ScenarioResult(
        params=params, filters=filters, as_of=as_of, snapshot_id=snapshot_for(con, as_of),
        by_department=by_dept, claims=int(claims),
        baseline=Decimal(baseline).quantize(Decimal("0.01")),
        simulated=Decimal(simulated).quantize(Decimal("0.01")),
        affected_claims=int(affected), review_flags=int(flags), procurement=procurement)


def ensure_table(con) -> None:
    con.execute("""CREATE TABLE IF NOT EXISTS scenario_runs (
        run_id VARCHAR, snapshot_id VARCHAR, as_of TIMESTAMP, policy_version VARCHAR,
        parameters_json VARCHAR, filters_json VARCHAR, created_at TIMESTAMP,
        population_count BIGINT, baseline DECIMAL(18, 2), simulated DECIMAL(18, 2),
        savings DECIMAL(18, 2), savings_rate DECIMAL(9, 2), affected_count BIGINT, review_flags BIGINT,
        procurement_baseline DECIMAL(18, 2), procurement_simulated DECIMAL(18, 2),
        procurement_savings DECIMAL(18, 2), rule_version VARCHAR, code_commit VARCHAR)""")


def save_run(con, result: ScenarioResult) -> tuple[str, bool]:
    """Persist a run. Returns (run_id, created). Re-saving identical inputs creates nothing."""
    ensure_table(con)
    run_id = result.run_id
    if con.execute("SELECT 1 FROM scenario_runs WHERE run_id = ?", [run_id]).fetchone():
        return run_id, False
    con.execute("INSERT INTO scenario_runs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", [
        run_id, result.snapshot_id, result.as_of, result.params.policy_version,
        json.dumps(result.params.to_json_dict()), json.dumps(result.filters.to_json_dict()), datetime.now(),
        result.claims, result.baseline, result.simulated, result.savings, result.savings_rate,
        result.affected_claims, result.review_flags, result.procurement["baseline"],
        result.procurement["simulated"], result.procurement["savings"], config.RULE_VERSION, db.code_commit()])
    return run_id, True
