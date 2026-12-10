"""DuckDB connection and run-log helpers for the local build.

Locally, DuckDB stands in for Databricks SQL + Delta. Table names match the Databricks
notebooks (bronze_*, silver_*, gold_*) so the SQL reads the same in both places.
"""
from __future__ import annotations

import subprocess
import uuid
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path

import duckdb

from src import config


def connect(path: Path | str = config.DB_PATH, read_only: bool = False) -> duckdb.DuckDBPyConnection:
    path = Path(path) if str(path) != ":memory:" else path
    if isinstance(path, Path):
        if read_only and not path.exists():
            raise FileNotFoundError(f"No warehouse at {path}. Run `python -m src.pipeline.run all` first.")
        path.parent.mkdir(parents=True, exist_ok=True)
        return duckdb.connect(str(path), read_only=read_only)
    return duckdb.connect(":memory:")


@contextmanager
def transaction(con: duckdb.DuckDBPyConnection):
    """All-or-nothing unit of work. Note: unlike DuckDB, Delta commits are per table, so
    the Databricks notebooks rely on idempotent reruns instead of multi-table rollback."""
    con.execute("BEGIN TRANSACTION")
    try:
        yield con
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise


def setup(con: duckdb.DuckDBPyConnection) -> None:
    """Create the operational tables every stage writes to."""
    con.execute("""
        CREATE TABLE IF NOT EXISTS batch_log (
            batch_id VARCHAR, stage VARCHAR, status VARCHAR, recorded_at TIMESTAMP,
            file_checksums VARCHAR, finished_at TIMESTAMP,
            PRIMARY KEY (batch_id, stage)
        )""")
    con.execute("""
        CREATE TABLE IF NOT EXISTS pipeline_runs (
            run_id VARCHAR, stage VARCHAR, entity VARCHAR, batch_id VARCHAR,
            rows_in BIGINT, rows_valid BIGINT, rows_quarantined BIGINT, rows_duplicate_dropped BIGINT,
            rows_inserted BIGINT, rows_updated BIGINT, rows_deleted BIGINT,
            status VARCHAR, message VARCHAR, started_at TIMESTAMP, finished_at TIMESTAMP
        )""")


def batch_done(con, batch_id: str, stage: str) -> bool:
    row = con.execute(
        "SELECT status FROM batch_log WHERE batch_id = ? AND stage = ?", [batch_id, stage]
    ).fetchone()
    return bool(row and row[0] == "SUCCESS")


def mark_batch(con, batch_id: str, stage: str, recorded_at: str, checksums: str = "") -> None:
    con.execute("""
        INSERT INTO batch_log VALUES (?, ?, 'SUCCESS', ?, ?, ?)
        ON CONFLICT (batch_id, stage) DO UPDATE SET status = 'SUCCESS', finished_at = excluded.finished_at
    """, [batch_id, stage, recorded_at, checksums, datetime.now()])


def log_run(con, **kw) -> None:
    cols = ["run_id", "stage", "entity", "batch_id", "rows_in", "rows_valid", "rows_quarantined",
            "rows_duplicate_dropped", "rows_inserted", "rows_updated", "rows_deleted", "status",
            "message", "started_at", "finished_at"]
    kw.setdefault("run_id", uuid.uuid4().hex[:12])
    kw.setdefault("finished_at", datetime.now())
    kw.setdefault("status", "SUCCESS")
    con.execute(f"INSERT INTO pipeline_runs ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})",
                [kw.get(c) for c in cols])


def table_exists(con, name: str) -> bool:
    return bool(con.execute(
        "SELECT 1 FROM information_schema.tables WHERE table_name = ?", [name]).fetchone())


def code_commit() -> str:
    """Git commit of the code that produced a run, or 'uncommitted' outside a repo."""
    try:
        out = subprocess.run(["git", "rev-parse", "--short", "HEAD"], cwd=config.ROOT,
                             capture_output=True, text=True, timeout=5)
        if out.returncode == 0:
            dirty = subprocess.run(["git", "status", "--porcelain"], cwd=config.ROOT,
                                   capture_output=True, text=True, timeout=5).stdout.strip()
            return out.stdout.strip() + ("-dirty" if dirty else "")
    except (OSError, subprocess.SubprocessError):
        pass
    return "uncommitted"


def read_sql(name: str) -> str:
    return (config.SQL_DIR / name).read_text(encoding="utf-8")
