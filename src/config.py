"""Shared configuration for the local ChronoAudit build.

Everything that changes a result (seed, rule version, batch timestamps) lives here,
so a snapshot manifest can record exactly what produced it.
"""
from __future__ import annotations

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = ROOT / "data"
DB_PATH = ROOT / "warehouse" / "chronoaudit.duckdb"
SQL_DIR = ROOT / "sql" / "duckdb"

SEED = 42
RULE_VERSION = "rules-v1.0"
CURRENCY = "INR"
VALID_CURRENCIES = ("INR",)

# Logical "system time" for each batch. In a live feed this would be the commit time of
# the load; a fixed timestamp keeps as-of queries reproducible across reruns and machines.
BATCHES = {
    "batch_1": {"recorded_at": "2026-01-05 18:00:00", "snapshot_id": "S001"},
    "batch_2": {"recorded_at": "2026-02-10 18:00:00", "snapshot_id": "S002"},
}

# Entity load order matters: dimensions before facts so foreign-key checks can run.
ENTITIES = (
    "departments",
    "vendors",
    "products",
    "policies",
    "contracts",
    "invoice_lines",
    "payments",
    "expenses",
)

# Severity bands for findings, in INR.
SEVERITY_HIGH = 50_000
SEVERITY_MEDIUM = 10_000
