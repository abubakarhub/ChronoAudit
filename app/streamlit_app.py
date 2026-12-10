"""ChronoAudit dashboard (local Streamlit app over the DuckDB warehouse).

    streamlit run app/streamlit_app.py

This is the fallback serving path the blueprint allows: a local app reading the Gold and
history tables produced by `python -m src.pipeline.run all`. Reads use a read-only
connection; only "Save run" opens a short write connection to append to scenario_runs.
On Databricks the same queries back the AI/BI dashboard (sql/databricks/dashboard_datasets.sql).
"""
from __future__ import annotations

import json
import sys
from datetime import date, datetime, time
from decimal import Decimal
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src import config  # noqa: E402
from src.pipeline import db, scenario, timemachine  # noqa: E402
from src.policy_engine import PolicyParams, PolicyValidationError  # noqa: E402

NAVY, TEAL, RED, INK, PAPER, MUTED, GRID = "#14213D", "#0F8B8D", "#B23A48", "#1B2A41", "#FAF7F2", "#6B7280", "#D9D4CA"
RULE_LABELS = {"R1": "R1 · Price above contract", "R2a": "R2a · Exact duplicate payment",
               "R2b": "R2b · Fuzzy duplicate payment", "R3": "R3 · No valid contract"}

st.set_page_config(page_title="ChronoAudit", page_icon="⏱", layout="wide")
st.markdown(f"""
<style>
  .stApp {{ background: {PAPER}; color: {INK}; }}
  header[data-testid="stHeader"] {{ background: {PAPER}; }}
  h1, h2, h3 {{ color: {INK}; letter-spacing: -0.01em; }}
  .ca-badge {{ display:inline-block; padding:2px 10px; border-radius:999px; font-size:12px; font-weight:600;
              background:#FDECEE; color:{RED}; border:1px solid #F3C6CC; margin-left:8px; vertical-align:middle; }}
  .ca-card {{ background:#FFFFFF; border:1px solid {GRID}; border-radius:10px; padding:14px 16px; height:100%; }}
  .ca-card .label {{ font-size:12px; color:{MUTED}; text-transform:uppercase; letter-spacing:.04em; }}
  .ca-card .value {{ font-size:26px; font-weight:650; color:{INK}; margin-top:2px; font-variant-numeric: tabular-nums; }}
  .ca-card .value.red {{ color:{RED}; }}
  .ca-card .value.teal {{ color:{TEAL}; }}
  .ca-card .sub {{ font-size:12px; color:{MUTED}; margin-top:2px; }}
  .ca-note {{ background:#F1EEE7; border-left:3px solid {TEAL}; padding:10px 14px; border-radius:4px;
             font-size:13px; color:{INK}; }}
</style>""", unsafe_allow_html=True)


# ----------------------------------------------------------------------------- formatting
def inr(value, decimals: int = 2) -> str:
    """Indian digit grouping: 12345678.9 -> ₹1,23,45,678.90"""
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return "—"
    d = Decimal(str(value)).quantize(Decimal(1) / (10 ** decimals) if decimals else Decimal(1))
    sign = "-" if d < 0 else ""
    whole, _, frac = f"{abs(d):.{decimals}f}".partition(".")
    if len(whole) > 3:
        head, tail = whole[:-3], whole[-3:]
        groups = []
        while len(head) > 2:
            groups.insert(0, head[-2:])
            head = head[:-2]
        if head:
            groups.insert(0, head)
        whole = ",".join(groups + [tail])
    return f"{sign}₹{whole}" + (f".{frac}" if decimals else "")


def inr_short(value) -> str:
    if value is None:
        return "—"
    v = Decimal(str(value))
    if abs(v) >= Decimal("10000000"):
        return f"₹{v / Decimal('10000000'):,.2f} Cr"
    if abs(v) >= Decimal("100000"):
        return f"₹{v / Decimal('100000'):,.2f} L"
    return inr(v, 0)


def card(label: str, value: str, sub: str = "", tone: str = "") -> str:
    return (f'<div class="ca-card"><div class="label">{label}</div>'
            f'<div class="value {tone}">{value}</div><div class="sub">{sub}</div></div>')


def cards(items: list[tuple]) -> None:
    for col, item in zip(st.columns(len(items)), items):
        col.markdown(card(*item), unsafe_allow_html=True)


def show_chart(chart: alt.Chart) -> None:
    """Explicit colours so charts look the same whatever the viewer's light/dark setting."""
    chart = (chart.configure(background="#FFFFFF", padding=12)
             .configure_axis(labelColor=INK, titleColor=MUTED, gridColor=GRID, domainColor=GRID, tickColor=GRID,
                             labelFontSize=12, titleFontSize=12)
             .configure_legend(labelColor=INK, titleColor=MUTED, orient="bottom")
             .configure_view(stroke=None))
    st.altair_chart(chart, theme=None, use_container_width=True)


# ----------------------------------------------------------------------------- data access
@st.cache_data(show_spinner=False)
def q(sql: str, params: tuple = ()) -> pd.DataFrame:
    con = db.connect(read_only=True)
    try:
        return con.execute(sql, dict(params) if params else None).df()
    finally:
        con.close()


@st.cache_data(show_spinner=False)
def q1(sql: str, params: tuple = ()) -> tuple:
    con = db.connect(read_only=True)
    try:
        return con.execute(sql, dict(params) if params else None).fetchone()
    finally:
        con.close()


def with_ro(fn, *args, **kwargs):
    con = db.connect(read_only=True)
    try:
        return fn(con, *args, **kwargs)
    finally:
        con.close()


def dept_clause(column: str, depts: tuple) -> str:
    return f"AND (len($depts::VARCHAR[]) = 0 OR list_contains($depts::VARCHAR[], {column}))"


@st.cache_resource(show_spinner="First start: building the demo warehouse from the synthetic data (about 10 seconds)...")
def ensure_warehouse() -> bool:
    """A hosted copy (e.g. Streamlit Community Cloud) starts without the git-ignored warehouse,
    so build it once per server from the committed CSVs. Locally it already exists and this is a no-op."""
    if config.DB_PATH.exists():
        return True
    from src.generate_data import write_dataset
    from src.pipeline import run as pipeline

    if not (config.DATA_DIR / "batch_1" / "_batch.json").exists():
        write_dataset(config.DATA_DIR, seed=config.SEED)
    con = db.connect()
    try:
        pipeline.run_all(con, config.SEED)
    except Exception:
        con.close()
        config.DB_PATH.unlink(missing_ok=True)  # never leave a half-built warehouse behind
        raise
    con.close()
    return True


ensure_warehouse()

snapshots = q("SELECT DISTINCT snapshot_id, as_of FROM snapshot_manifest ORDER BY as_of")
if snapshots.empty:
    st.error("The warehouse has no snapshots yet. Run `python -m src.pipeline.run all`.")
    st.stop()
departments = q("SELECT department_id, name FROM silver_departments ORDER BY department_id")
dept_name = dict(zip(departments.department_id, departments.name))
vendors = q("SELECT vendor_id, name FROM silver_vendors")
vendor_name = dict(zip(vendors.vendor_id, vendors.name))

# ----------------------------------------------------------------------------- sidebar
with st.sidebar:
    st.markdown("## ⏱ ChronoAudit")
    st.caption("Policy backtesting & financial time machine")
    page = st.radio("Page", ["Overview", "Leakage explorer", "Time machine", "Policy lab", "Data health"],
                    label_visibility="collapsed")
    st.divider()
    snap_ids = list(snapshots.snapshot_id)
    snap = st.selectbox("Snapshot", snap_ids, index=len(snap_ids) - 1,
                        format_func=lambda s: f"{s} · as of {snapshots.set_index('snapshot_id').as_of[s]:%d %b %Y %H:%M}")
    snap_as_of = pd.Timestamp(snapshots.set_index("snapshot_id").as_of[snap]).to_pydatetime()
    sel_depts = tuple(st.multiselect("Departments", list(dept_name), format_func=lambda d: f"{d} · {dept_name[d]}",
                                     placeholder="All departments"))
    st.divider()
    st.caption("Synthetic demo data. Amounts are candidates for review; savings are modeled, not actual.")

st.markdown(f"<h1 style='margin-bottom:0'>{page} <span class='ca-badge'>Synthetic demo data</span></h1>",
            unsafe_allow_html=True)
st.caption(f"Snapshot {snap} · as of {snap_as_of:%d %b %Y %H:%M} · rules {config.RULE_VERSION}"
           + (f" · {len(sel_depts)} department(s)" if sel_depts else " · all departments"))

findings = q(f"""SELECT * FROM gold_findings WHERE snapshot_id = $snap {dept_clause('department_id', sel_depts)}""",
             (("snap", snap), ("depts", list(sel_depts))))
findings["rule"] = findings.rule_id.map(RULE_LABELS)
findings["department"] = findings.department_id.map(dept_name)
findings["vendor"] = findings.vendor_id.map(vendor_name)


def rule_totals(rule_ids) -> tuple[int, Decimal]:
    row = q1(f"""SELECT count(*), coalesce(sum(candidate_amount), 0) FROM gold_findings
                 WHERE snapshot_id = $snap AND list_contains($rules::VARCHAR[], rule_id)
                 {dept_clause('department_id', sel_depts)}""",
             (("snap", snap), ("rules", list(rule_ids)), ("depts", list(sel_depts))))
    return int(row[0]), row[1]


# ============================================================================= Overview
if page == "Overview":
    spend = q1(f"""
        SELECT (SELECT coalesce(sum(qty * unit_price), 0) FROM silver_invoice_lines_hist
                WHERE recorded_from <= $as_of AND (recorded_to > $as_of OR recorded_to IS NULL)
                {dept_clause('department_id', sel_depts)}),
               (SELECT count(*) FROM silver_invoice_lines_hist
                WHERE recorded_from <= $as_of AND (recorded_to > $as_of OR recorded_to IS NULL)
                {dept_clause('department_id', sel_depts)}),
               (SELECT coalesce(sum(amount), 0) FROM silver_expenses_hist
                WHERE recorded_from <= $as_of AND (recorded_to > $as_of OR recorded_to IS NULL)
                  AND status = 'APPROVED' {dept_clause('department_id', sel_depts)}),
               (SELECT count(*) FROM silver_expenses_hist
                WHERE recorded_from <= $as_of AND (recorded_to > $as_of OR recorded_to IS NULL)
                  AND status = 'APPROVED' {dept_clause('department_id', sel_depts)})""",
              (("as_of", snap_as_of), ("depts", list(sel_depts))))
    r1n, r1a = rule_totals(["R1"])
    r2n, r2a = rule_totals(["R2a"])
    r2bn, r2ba = rule_totals(["R2b"])
    r3n, r3a = rule_totals(["R3"])
    last = q1("SELECT batch_id, finished_at FROM batch_log WHERE stage = 'gold' AND status = 'SUCCESS' "
              "ORDER BY recorded_at DESC LIMIT 1")

    cards([
        ("Procurement spend analysed", inr_short(spend[0]), f"{spend[1]:,} invoice lines as of snapshot"),
        ("Approved reimbursements", inr_short(spend[2]), f"{spend[3]:,} approved claims"),
        ("Review candidates", f"{len(findings):,}", "findings across all rules", "red"),
        ("Latest successful batch", last[0] if last else "—", f"gold built {last[1]:%d %b %H:%M}" if last else ""),
    ])
    st.write("")
    cards([
        ("R1 · Overcharge vs contract", inr_short(r1a), f"{r1n} invoice lines", "red"),
        ("R2a · Exact duplicate payments", inr_short(r2a), f"{r2n} candidates, review before recovery", "red"),
        ("R2b · Fuzzy duplicate payments", inr_short(r2ba), f"{r2bn} candidates, more false positives expected", "red"),
        ("R3 · Uncontracted exposure", inr_short(r3a), f"{r3n} lines, exposure, not proven loss"),
    ])
    st.markdown("<div class='ca-note' style='margin-top:12px'>Category totals are shown separately and are "
                "<b>not summed</b>: an overcharged line (R1) and a duplicate payment of the same invoice (R2a) "
                "can describe the same money.</div>", unsafe_allow_html=True)

    c1, c2 = st.columns(2)
    with c1:
        st.subheader("Candidate amount by rule")
        by_rule = findings.groupby("rule", as_index=False).agg(amount=("candidate_amount", "sum"),
                                                              findings=("finding_id", "count"))
        show_chart(alt.Chart(by_rule).mark_bar(color=RED, cornerRadiusEnd=3).encode(
            x=alt.X("amount:Q", title="Candidate amount (INR)", axis=alt.Axis(format="~s", gridColor=GRID)),
            y=alt.Y("rule:N", title=None, sort="-x", axis=alt.Axis(labelLimit=240)),
            tooltip=["rule", alt.Tooltip("amount:Q", format=",.2f"), "findings"]).properties(height=240))
    with c2:
        st.subheader("Findings by department")
        by_dept = findings.groupby("department", as_index=False).agg(findings=("finding_id", "count"),
                                                                    amount=("candidate_amount", "sum"))
        show_chart(alt.Chart(by_dept).mark_bar(color="#8C8A84", cornerRadiusEnd=3).encode(
            x=alt.X("findings:Q", title="Findings", axis=alt.Axis(gridColor=GRID)),
            y=alt.Y("department:N", title=None, sort="-x", axis=alt.Axis(labelLimit=200)),
            tooltip=["department", "findings", alt.Tooltip("amount:Q", format=",.2f")]).properties(
                height=max(240, 26 * len(by_dept))))

# ============================================================================= Leakage explorer
elif page == "Leakage explorer":
    f1, f2, f3 = st.columns([2, 1, 2])
    rules = f1.multiselect("Rules", list(RULE_LABELS), default=list(RULE_LABELS), format_func=RULE_LABELS.get)
    sev = f2.multiselect("Severity", ["HIGH", "MEDIUM", "LOW"], default=["HIGH", "MEDIUM", "LOW"])
    vend = f3.multiselect("Vendors", sorted(findings.vendor_id.dropna().unique()),
                          format_func=lambda v: f"{v} · {vendor_name.get(v, '')}", placeholder="All vendors")
    view = findings[findings.rule_id.isin(rules) & findings.severity.isin(sev)]
    if vend:
        view = view[view.vendor_id.isin(vend)]

    st.subheader("Vendor ranking")
    rank = (view.groupby(["vendor_id", "vendor"], as_index=False)
            .agg(amount=("candidate_amount", "sum"), findings=("finding_id", "count"))
            .sort_values("amount", ascending=False).head(15))
    rank["label"] = rank.vendor_id + " · " + rank.vendor.fillna("")
    show_chart(alt.Chart(rank).mark_bar(color=RED, cornerRadiusEnd=3).encode(
        x=alt.X("amount:Q", title="Candidate amount (INR)", axis=alt.Axis(format="~s", gridColor=GRID)),
        y=alt.Y("label:N", title=None, sort="-x", axis=alt.Axis(labelLimit=320)),
        tooltip=["label", alt.Tooltip("amount:Q", format=",.2f"), "findings"]).properties(height=360))

    st.subheader(f"Findings ({len(view):,})")
    table = view[["finding_id", "rule", "severity", "entity_type", "entity_id", "vendor", "department",
                  "candidate_amount", "status"]].sort_values("candidate_amount", ascending=False).reset_index(drop=True)
    picked = st.dataframe(
        table, hide_index=True, use_container_width=True, height=320, on_select="rerun", selection_mode="single-row",
        column_config={"candidate_amount": st.column_config.NumberColumn("Candidate amount (INR)", format="%.2f")})
    st.download_button("Export findings as CSV", view.drop(columns=["rule"]).to_csv(index=False).encode("utf-8"),
                       file_name=f"chronoaudit_findings_{snap}.csv", mime="text/csv")

    rows = picked.selection.rows if picked and picked.selection else []
    st.subheader("Evidence")
    if not rows:
        st.info("Select a finding in the table to see its evidence.")
    else:
        f = view.set_index("finding_id").loc[table.iloc[rows[0]].finding_id]
        ev = json.loads(f.evidence_json)
        st.markdown(f"**{RULE_LABELS[f.rule_id]}** · {f.entity_type} `{f.entity_id}` · vendor "
                    f"{f.vendor_id} ({vendor_name.get(f.vendor_id, '')}) · severity **{f.severity}**")
        if f.rule_id == "R1":
            cards([("Billed unit price", inr(ev["unit_price"]), f"invoice {ev['invoice_id']} · {ev['invoice_date']}"),
                   ("Agreed unit price", inr(ev["agreed_price"]), f"contract {ev['contract_id']}", "teal"),
                   ("Quantity", f"{ev['qty']:,}", f"product {ev['product_id']}"),
                   ("Potential overcharge", inr(f.candidate_amount), f"{inr(ev['overcharge_per_unit'])} per unit", "red")])
        elif f.rule_id in ("R2a", "R2b"):
            cards([("Original payment", ev["original_payment_id"], f"ref {ev['original_reference']} · {ev['original_paid_at']}"),
                   ("Candidate payment", f.entity_id, f"ref {ev['candidate_reference']} · {ev['candidate_paid_at']}", "red"),
                   ("Amount", inr(f.candidate_amount), "same vendor, same amount"),
                   ("Why flagged", "Same invoice" if f.rule_id == "R2a" else ev["match_reason"].replace("_", " ").title(),
                    ev.get("candidate_invoice_id", ev.get("invoice_id", "")) if f.rule_id == "R2b"
                    else f"repeat #{ev['repeat_number']}")])
            st.caption("A candidate, not a confirmed loss: equal installments and recurring payments can match. "
                       "Check references, invoice balance and refunds before recovery.")
        else:
            cards([("Coverage status", ev["coverage_status"].replace("_", " ").title(), f"invoice {ev['invoice_id']}", "red"),
                   ("Invoice date", ev["invoice_date"], f"last contract end: {ev.get('last_contract_end') or '—'}"),
                   ("Line value", inr(f.candidate_amount), f"{ev['qty']} × {inr(ev['unit_price'])}")])
        with st.expander("Raw evidence_json"):
            st.json(ev)

# ============================================================================= Time machine
elif page == "Time machine":
    st.markdown("<div class='ca-note'>Reconstructed from the <b>SCD Type 2 history tables</b> (system of record). "
                "Each version is valid in system time from <code>recorded_from</code> to <code>recorded_to</code>; "
                "business dates are kept separately, so late-arriving records do not rewrite what was known earlier. "
                "Delta <code>VERSION AS OF</code> is shown only in the Databricks notebook: default retention "
                "(7 days of files, 30 days of log) makes it unsafe as audit history.</div>", unsafe_allow_html=True)
    st.write("")
    c0, c1, c2 = st.columns([1, 2, 2])
    entity = c0.selectbox("Records", ["expenses", "invoice_lines"], format_func=lambda e: e.replace("_", " ").title())
    options = [f"{r.snapshot_id} · {r.as_of:%d %b %Y %H:%M}" for r in snapshots.itertuples()] + ["Custom time…"]

    def pick(col, label, default):
        choice = col.selectbox(label, options, index=default)
        if choice == "Custom time…":
            d = col.date_input(f"{label} date", value=date(2026, 1, 20), key=label + "d")
            t = col.time_input(f"{label} time", value=time(12, 0), key=label + "t")
            return datetime.combine(d, t)
        return pd.Timestamp(snapshots.as_of.iloc[options.index(choice)]).to_pydatetime()

    a = pick(c1, "Snapshot A", 0)
    b = pick(c2, "Snapshot B", len(snapshots) - 1)
    try:
        res = with_ro(timemachine.diff, entity, a, b)
    except timemachine.SnapshotUnavailableError as err:
        st.error(f"Snapshot unavailable: {err} No historical results are shown rather than invented ones.")
        st.stop()
    cards([
        ("Total at A", inr_short(res.total_a), f"{a:%d %b %Y %H:%M}"),
        ("Total at B", inr_short(res.total_b), f"{b:%d %b %Y %H:%M}"),
        ("Net change", inr_short(res.total_b - res.total_a), "B minus A", "red" if res.total_b != res.total_a else ""),
        ("Added / Removed / Changed", f"{res.counts['ADDED']} / {res.counts['REMOVED']} / {res.counts['CHANGED']}",
         f"{res.counts['UNCHANGED']:,} unchanged"),
        ("Reconciliation", "✓ Reconciles" if res.reconciles else "✗ Does not reconcile",
         "total A + changes = total B", "teal" if res.reconciles else "red"),
    ])
    st.write("")
    left, right = st.columns([3, 2])
    with left:
        st.subheader("Changed records")
        rows = res.rows.copy()
        if sel_depts:
            rows = rows[rows.department_id.isin(sel_depts)]
        types = st.multiselect("Change types", ["ADDED", "REMOVED", "CHANGED"], default=["ADDED", "REMOVED", "CHANGED"])
        rows = rows[rows.change_type.isin(types)]
        # Corrections first: they are what an auditor asks about; additions are usually late arrivals.
        rows = rows.sort_values("change_type", key=lambda c: c.map({"CHANGED": 0, "REMOVED": 1, "ADDED": 2}))
        st.dataframe(rows, hide_index=True, use_container_width=True, height=360, column_config={
            "old_amount": st.column_config.NumberColumn("Old amount", format="%.2f"),
            "new_amount": st.column_config.NumberColumn("New amount", format="%.2f"),
            "amount_delta": st.column_config.NumberColumn("Delta", format="%.2f")})
    with right:
        st.subheader("Change timeline")
        tl = with_ro(timemachine.change_timeline, entity)
        tl["recorded"] = pd.to_datetime(tl.recorded_at).dt.strftime("%d %b %Y %H:%M")
        show_chart(alt.Chart(tl).mark_bar().encode(
            x=alt.X("recorded:N", title="System time (recorded)", axis=alt.Axis(labelAngle=0)),
            y=alt.Y("versions:Q", title="Versions", scale=alt.Scale(type="symlog")),
            color=alt.Color("event:N", scale=alt.Scale(domain=["INSERT", "UPDATE", "CLOSED"],
                                                       range=["#8C8A84", TEAL, RED]), title=None),
            xOffset="event:N",
            tooltip=["recorded", "event", "versions"]).properties(height=320))
        st.caption("Log scale. INSERT = first version of a record; UPDATE = a correction opened a new version; "
                   "CLOSED = a version was superseded or deleted.")

# ============================================================================= Policy lab
elif page == "Policy lab":
    policies = q("SELECT * FROM silver_policies ORDER BY version")
    ctl, out = st.columns([1, 2.4])
    with ctl:
        st.subheader("Controls")
        preset = st.selectbox("Start from policy", ["Custom"] + [f"{r.policy_id} v{r.version} ({r.status.lower()})"
                                                              for r in policies.itertuples()], index=len(policies))
        p = policies.iloc[[f"{r.policy_id} v{r.version} ({r.status.lower()})" for r in policies.itertuples()].index(preset)] \
            if preset != "Custom" else None
        cap = st.number_input("Expense cap (INR)", value=float(p.cap) if p is not None else 5000.0, step=500.0)
        thr = st.number_input("Approval threshold (INR)", value=float(p.approval_threshold) if p is not None else 10000.0,
                              step=1000.0)
        disc = st.number_input("Negotiated discount on eligible invoice lines (%)",
                               value=float(p.discount_pct) if p is not None else 0.0, step=0.5)
        cats = st.multiselect("Expense categories", ["TRAVEL", "LODGING", "MEALS", "SUPPLIES", "TRAINING"],
                              default=["TRAVEL"], placeholder="All categories")
        dates = st.date_input("Claim / invoice dates", value=(date(2025, 1, 1), date(2025, 12, 31)))
        st.caption(f"Population frozen at snapshot {snap} ({snap_as_of:%d %b %Y %H:%M}); same filters apply to "
                   "baseline and scenario.")
    if len(dates) != 2:  # the range picker returns one date while the user is mid-selection
        out.info("Pick both a start and an end date.")
        st.stop()
    d_from, d_to = dates
    try:
        params = PolicyParams.build(cap, thr, disc, policy_version=preset)
    except PolicyValidationError as err:
        out.error(f"Invalid input: {err}")
        st.stop()
    filters = scenario.Filters(date_from=d_from, date_to=d_to, categories=tuple(cats), departments=sel_depts)
    res = with_ro(scenario.run_scenario, params, snap_as_of, filters)
    with out:
        st.subheader("Result")
        rate = f"{res.savings_rate}% of baseline" if res.savings_rate is not None else "Savings rate N/A (zero baseline)"
        cards([("Historical spend", inr_short(res.baseline), f"{res.claims:,} approved claims"),
               ("Simulated spend", inr_short(res.simulated), f"cap {inr(params.cap, 0)} on eligible claims", "teal"),
               ("Modeled savings", inr_short(res.savings), rate, "red")])
        st.write("")
        pr = res.procurement
        cards([("Affected claims", f"{res.affected_claims:,} / {res.claims:,}", "claims reduced by the cap"),
               ("Review flags", f"{res.review_flags:,}", f"claims above {inr(params.approval_threshold, 0)}; no spend reduction"),
               ("Procurement discount", inr_short(pr["savings"]),
                f"{pr['eligible_lines']:,} of {pr['lines']:,} lines eligible at {params.discount_pct}%")])
        st.write("")
        if res.by_department.empty:
            st.warning("No approved claims match these filters at this snapshot.")
        else:
            d = res.by_department.copy()
            d["department"] = d.department_id.map(dept_name)
            long = d.melt(id_vars=["department"], value_vars=["baseline", "simulated"], var_name="series",
                          value_name="amount")
            show_chart(alt.Chart(long).mark_bar(cornerRadiusEnd=2).encode(
                y=alt.Y("department:N", title=None, sort="-x", axis=alt.Axis(labelLimit=200)),
                x=alt.X("amount:Q", title="INR", axis=alt.Axis(format="~s", gridColor=GRID)),
                color=alt.Color("series:N", scale=alt.Scale(domain=["baseline", "simulated"], range=["#B9B4AA", TEAL]),
                                title=None),
                yOffset="series:N",
                tooltip=["department", "series", alt.Tooltip("amount:Q", format=",.2f")]).properties(height=430))
        st.markdown("<div class='ca-note'><b>Assumptions.</b> Historical transactions are held fixed. The model does "
                    "not include changes in employee behaviour, supplier negotiation success, compliance cost or future "
                    "volume, so these are modeled savings, not a forecast. The cap applies only to approved, eligible "
                    "claims. The approval threshold only flags claims for review. The discount applies only to invoice "
                    "lines marked eligible. Procurement and reimbursement populations do not overlap.</div>",
                    unsafe_allow_html=True)
        st.write("")
        if st.button("Save run", type="primary"):
            con = db.connect()  # short write connection, scenario_runs only
            try:
                run_id, created = scenario.save_run(con, res)
            finally:
                con.close()
            st.cache_data.clear()
            st.success(f"Saved as {run_id}." if created else f"Already saved as {run_id} (same inputs and snapshot).")
        st.subheader("Saved runs")
        st.dataframe(q("""SELECT run_id, snapshot_id, policy_version, parameters_json, filters_json, population_count,
                                 baseline, simulated, savings, savings_rate, affected_count, review_flags,
                                 procurement_savings, created_at
                          FROM scenario_runs ORDER BY created_at DESC"""), hide_index=True, use_container_width=True)

# ============================================================================= Data health
elif page == "Data health":
    runs = q("""SELECT batch_id, entity, rows_in, rows_valid, rows_quarantined, rows_duplicate_dropped,
                       rows_inserted, rows_updated, rows_deleted, finished_at
                FROM pipeline_runs WHERE stage = 'silver' ORDER BY batch_id, finished_at""")
    runs["reconciles"] = runs.rows_in == runs.rows_valid + runs.rows_quarantined
    mismatch = q1("""SELECT count(*) FROM silver_expenses s
                     FULL OUTER JOIN (SELECT * FROM silver_expenses_hist WHERE is_current) h USING (claim_id)
                     WHERE s.row_hash IS DISTINCT FROM h.row_hash""")[0]
    dup_keys = q1("""SELECT (SELECT count(*) - count(DISTINCT claim_id) FROM silver_expenses)
                          + (SELECT count(*) - count(DISTINCT line_id) FROM silver_invoice_lines)
                          + (SELECT count(*) - count(DISTINCT payment_id) FROM silver_payments)""")[0]
    batches = q("SELECT * FROM batch_log ORDER BY recorded_at, stage")
    cards([("Batches loaded", f"{batches[batches.stage == 'gold'].shape[0]} / {len(config.BATCHES)}", "gold built"),
           ("Rows quarantined", f"{int(runs.rows_quarantined.sum()):,}", "all batches, all tables", "red"),
           ("Row-count reconciliation", "✓ All stages" if runs.reconciles.all() else "✗ Check runs",
            "rows in = valid + quarantined", "teal" if runs.reconciles.all() else "red"),
           ("Duplicate business keys", f"{dup_keys}", "in Silver current tables", "teal" if dup_keys == 0 else "red"),
           ("History vs current", "✓ Consistent" if mismatch == 0 else f"✗ {mismatch} mismatches",
            "silver_expenses = current hist versions", "teal" if mismatch == 0 else "red")])
    st.write("")
    c1, c2 = st.columns([3, 2])
    with c1:
        st.subheader("Silver stage runs")
        st.dataframe(runs, hide_index=True, use_container_width=True)
    with c2:
        st.subheader("Quarantine reasons")
        qr = q("""SELECT 'expenses' AS source_table, reason_code, count(*) AS n FROM quarantine_expenses GROUP BY ALL
                  UNION ALL SELECT 'invoice_lines', reason_code, count(*) FROM quarantine_invoice_lines GROUP BY ALL
                  UNION ALL SELECT 'payments', reason_code, count(*) FROM quarantine_payments GROUP BY ALL
                  UNION ALL SELECT 'contracts', reason_code, count(*) FROM quarantine_contracts GROUP BY ALL""")
        show_chart(alt.Chart(qr).mark_bar(cornerRadiusEnd=2).encode(
            x=alt.X("sum(n):Q", title="Rows"), y=alt.Y("reason_code:N", title=None, sort="-x"),
            color=alt.Color("source_table:N", title=None,
                            scale=alt.Scale(range=[NAVY, TEAL, "#8C8A84", RED])),
            tooltip=["source_table", "reason_code", "n"]).properties(height=300))
    st.subheader("Quarantined rows (raw records kept for review)")
    table = st.selectbox("Table", ["expenses", "invoice_lines", "payments", "contracts"])
    st.dataframe(q(f"SELECT batch_id, source_row, business_key, reason_code, raw_record FROM quarantine_{table} "
                   f"ORDER BY batch_id, source_row"), hide_index=True, use_container_width=True, height=240)

    st.subheader("Reproducibility: snapshot manifest")
    st.dataframe(q("""SELECT snapshot_id, table_name, as_of, batch_id, row_count, content_hash, delta_version,
                             rule_version, code_commit, seed, captured_at
                      FROM snapshot_manifest ORDER BY snapshot_id, table_name"""),
                 hide_index=True, use_container_width=True, height=240)
    st.subheader("Rule evaluation against injected truth labels")
    st.dataframe(q("SELECT * FROM gold_rule_evaluation ORDER BY snapshot_id, rule_id"), hide_index=True,
                 use_container_width=True)
    st.caption("Measured on synthetic data whose anomalies were designed alongside the rules, so high recall here "
               "shows the rules do what they claim, not how they would perform on real ledgers. R2a false "
               "positives are legitimate equal-split installments, kept on purpose.")
    st.subheader("Batch log")
    st.dataframe(batches, hide_index=True, use_container_width=True)
