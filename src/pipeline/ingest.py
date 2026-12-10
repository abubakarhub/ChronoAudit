"""Bronze: append raw CSV rows exactly as received, plus lineage columns.

Bronze never fixes or drops anything; every column is stored as text so a malformed value
is kept for the quarantine report instead of failing the load. Retry safety comes from
batch_log: a batch that already loaded is skipped, and a batch whose files changed since
it loaded is refused, because silently reloading different content would rewrite history.
"""
from __future__ import annotations

import hashlib
import json
from datetime import datetime
from pathlib import Path

from src import config
from src.pipeline import db


class BatchChangedError(RuntimeError):
    pass


def _checksums(batch_dir: Path) -> dict[str, str]:
    return {p.name: hashlib.sha256(p.read_bytes()).hexdigest()[:16]
            for p in sorted(batch_dir.glob("*.csv"))}


def ingest_batch(con, batch_dir: Path) -> dict:
    meta = json.loads((batch_dir / "_batch.json").read_text(encoding="utf-8"))
    batch_id, recorded_at = meta["batch_id"], meta["recorded_at"]
    checksums = _checksums(batch_dir)
    checksum_json = json.dumps(checksums, sort_keys=True)

    if db.batch_done(con, batch_id, "bronze"):
        stored = con.execute("SELECT file_checksums FROM batch_log WHERE batch_id = ? AND stage = 'bronze'",
                             [batch_id]).fetchone()[0]
        if stored != checksum_json:
            raise BatchChangedError(
                f"{batch_id} was already loaded with different file contents. "
                "Use a new batch_id for new data; reloading would rewrite Bronze history.")
        print(f"  bronze: {batch_id} already loaded, skipped (idempotent rerun)")
        return {"batch_id": batch_id, "skipped": True}

    loaded = {}
    started = datetime.now()
    with db.transaction(con):
        for entity in config.ENTITIES:
            path = batch_dir / f"{entity}.csv"
            if not path.exists():
                continue
            src = (f"read_csv('{path.as_posix()}', header = true, all_varchar = true, "
                   f"quote = '\"', escape = '\"')")
            select = (f"SELECT *, '{batch_id}' AS batch_id, '{path.name}' AS source_file, "
                      f"row_number() OVER () AS source_row, now()::TIMESTAMP AS ingested_at FROM {src}")
            table = f"bronze_{entity}"
            if not db.table_exists(con, table):
                con.execute(f"CREATE TABLE {table} AS {select} LIMIT 0")
            n = con.execute(f"INSERT INTO {table} BY NAME {select}").fetchone()[0]
            loaded[entity] = n
            db.log_run(con, stage="bronze", entity=entity, batch_id=batch_id, rows_in=n,
                       rows_inserted=n, started_at=started)
        db.mark_batch(con, batch_id, "bronze", recorded_at, checksum_json)
    print(f"  bronze: {batch_id} loaded " + ", ".join(f"{k}={v}" for k, v in loaded.items()))
    return {"batch_id": batch_id, "skipped": False, "rows": loaded}
