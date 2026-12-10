"""Time machine: reconstruct what the platform knew at any past moment, and diff two moments.

The SCD2 history tables are the system of record. Delta time travel (VERSION AS OF) is
shown only in the Databricks notebook, as a secondary demo: default retention (7 days of
data files, 30 days of log) makes it unsafe as audit history.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

import pandas as pd

from src.pipeline import db

HIST_TABLES = {"expenses": "silver_expenses_hist", "invoice_lines": "silver_invoice_lines_hist"}


class SnapshotUnavailableError(LookupError):
    """Raised instead of returning empty or invented history."""


def _as_ts(value) -> datetime:
    return value if isinstance(value, datetime) else datetime.fromisoformat(str(value))


def earliest_recorded(con, entity: str) -> datetime | None:
    return con.execute(f"SELECT min(recorded_from) FROM {HIST_TABLES[entity]}").fetchone()[0]


def check_available(con, entity: str, as_of) -> datetime:
    as_of = _as_ts(as_of)
    first = earliest_recorded(con, entity)
    if first is None:
        raise SnapshotUnavailableError(f"No history recorded for {entity} yet. Run the pipeline first.")
    if as_of < first:
        raise SnapshotUnavailableError(
            f"No {entity} data was recorded at or before {as_of:%Y-%m-%d %H:%M}. "
            f"The earliest recorded state is {first:%Y-%m-%d %H:%M}.")
    return as_of


def as_of_expenses(con, as_of) -> pd.DataFrame:
    as_of = check_available(con, "expenses", as_of)
    return con.execute(db.read_sql("asof_expenses.sql"), {"as_of": as_of}).df()


@dataclass
class DiffResult:
    entity: str
    as_of_a: datetime
    as_of_b: datetime
    rows: pd.DataFrame            # one row per record that is not UNCHANGED
    counts: dict                  # change_type -> count (including UNCHANGED)
    total_a: object
    total_b: object
    delta_by_type: dict           # change_type -> sum(amount_delta)

    @property
    def reconciles(self) -> bool:
        """Total at A plus every change must equal total at B, to the paisa."""
        return self.total_a + sum(self.delta_by_type.values()) == self.total_b


def diff(con, entity: str, as_of_a, as_of_b) -> DiffResult:
    a = check_available(con, entity, as_of_a)
    b = check_available(con, entity, as_of_b)
    sql = db.read_sql(f"diff_{entity}.sql").rstrip().rstrip(";")
    params = {"as_of_a": a, "as_of_b": b}
    summary = con.execute(f"""
        SELECT change_type, count(*), coalesce(sum(amount_delta), 0),
               coalesce(sum(old_amount), 0), coalesce(sum(new_amount), 0)
        FROM ({sql}) GROUP BY change_type""", params).fetchall()
    counts = {t: n for t, n, *_ in summary}
    delta = {t: d for t, _, d, _, _ in summary if t != "UNCHANGED"}
    total_a = sum((r[3] for r in summary), start=0)
    total_b = sum((r[4] for r in summary), start=0)
    rows = con.execute(f"SELECT * FROM ({sql}) WHERE change_type <> 'UNCHANGED' "
                       f"ORDER BY change_type, record_id", params).df()
    for t in ("ADDED", "REMOVED", "CHANGED", "UNCHANGED"):
        counts.setdefault(t, 0)
    return DiffResult(entity, a, b, rows, counts, total_a, total_b, delta)


def change_timeline(con, entity: str = "expenses") -> pd.DataFrame:
    """How many versions were opened or closed at each recorded time."""
    return con.execute(f"""
        SELECT recorded_from AS recorded_at, version_op AS event, count(*) AS versions
        FROM {HIST_TABLES[entity]} GROUP BY 1, 2
        UNION ALL
        SELECT recorded_to, 'CLOSED', count(*) FROM {HIST_TABLES[entity]}
        WHERE recorded_to IS NOT NULL GROUP BY 1
        ORDER BY 1, 2""").df()
