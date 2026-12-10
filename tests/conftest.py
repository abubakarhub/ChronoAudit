"""Shared fixtures: a tiny hand-built dataset with known answers, and the full generated one."""
from __future__ import annotations

import csv
import json
from pathlib import Path

import pytest

from src import config
from src.generate_data import write_dataset
from src.pipeline import db, evaluate, gold, ingest, transform


def write_batch(root: Path, batch_id: str, tables: dict[str, list[dict]]) -> Path:
    batch_dir = root / batch_id
    batch_dir.mkdir(parents=True, exist_ok=True)
    for entity, rows in tables.items():
        with (batch_dir / f"{entity}.csv").open("w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator="\n")
            w.writeheader()
            w.writerows(rows)
    (batch_dir / "_batch.json").write_text(json.dumps(
        {"batch_id": batch_id, "recorded_at": config.BATCHES[batch_id]["recorded_at"]}), encoding="utf-8")
    return batch_dir


def line(line_id, invoice_id, product_id, date, qty, price, ts="2025-01-01 09:00:00"):
    return {"line_id": line_id, "invoice_id": invoice_id, "vendor_id": "V0001", "product_id": product_id,
            "department_id": "D001", "invoice_date": date, "qty": str(qty), "unit_price": price,
            "currency": "INR", "discount_eligible": "true", "source_updated_at": ts}


def payment(pid, invoice_id, amount, paid_at, ref):
    return {"payment_id": pid, "invoice_id": invoice_id, "vendor_id": "V0001", "amount": amount,
            "paid_at": paid_at, "reference": ref, "status": "SETTLED", "source_updated_at": paid_at}


def expense(cid, amount, eligible, ts, category="TRAVEL", status="APPROVED", op="UPSERT"):
    return {"claim_id": cid, "employee_id": "E0001", "department_id": "D001", "category": category,
            "claim_date": "2025-05-01", "amount": amount, "eligible": eligible, "status": status,
            "source_updated_at": ts, "op": op}


MINI_BATCH_1 = {
    "departments": [{"department_id": "D001", "name": "Finance"}],
    "vendors": [{"vendor_id": "V0001", "name": "Acme Supplies", "status": "ACTIVE"}],
    "products": [{"product_id": p, "name": n, "category": "Office Supplies", "list_price": lp}
                 for p, n, lp in [("P001", "Widget", "600.00"), ("P002", "Gadget", "100.00"), ("P003", "Gizmo", "50.00")]],
    "policies": [{"policy_id": "POL-EXP", "version": "1", "effective_date": "2025-01-01", "cap": "5000.00",
                  "approval_threshold": "10000.00", "discount_pct": "0.00", "status": "PROPOSED",
                  "description": "test"}],
    "contracts": [
        # Agreed price 500 for the overprice fixture.
        {"contract_id": "C1", "vendor_id": "V0001", "product_id": "P001", "start_date": "2025-01-01",
         "end_date": "2025-12-31", "agreed_price": "500.00", "currency": "INR"},
        # Two overlapping contracts for P002: both must be quarantined.
        {"contract_id": "C2", "vendor_id": "V0001", "product_id": "P002", "start_date": "2025-01-01",
         "end_date": "2025-12-31", "agreed_price": "90.00", "currency": "INR"},
        {"contract_id": "C3", "vendor_id": "V0001", "product_id": "P002", "start_date": "2025-06-01",
         "end_date": "2026-06-30", "agreed_price": "85.00", "currency": "INR"},
    ],
    "invoice_lines": [
        line("L1", "INV1", "P001", "2025-03-10", 100, "520.00"),   # R1: 100 x (520 - 500) = 2,000
        line("L2", "INV2", "P002", "2025-07-01", 10, "100.00"),    # ambiguous contract (overlap)
        line("L3", "INV3", "P003", "2025-07-02", 1, "50.00"),      # no contract at all
    ],
    "payments": [
        payment("PAY1", "INV1", "52000.00", "2025-04-01 10:00:00", "ACM-12345"),
        payment("PAY2", "INV1", "52000.00", "2025-04-05 10:00:00", "ACM-12345"),  # repeated settlement
        payment("PAY3", "INV2", "1000.00", "2025-07-10 10:00:00", "ACM-55555"),
        payment("PAY4", "INV3", "1000.00", "2025-07-20 10:00:00", "acm055555"),   # fuzzy duplicate of PAY3
    ],
    "expenses": [
        expense("CLM1", "1000.00", "true", "2025-05-02 10:00:00"),
        expense("CLM2", "8000.00", "true", "2025-05-02 10:00:00"),
        expense("CLM3", "8000.00", "false", "2025-05-02 10:00:00"),
    ],
}

MINI_BATCH_2 = {
    "expenses": [
        expense("CLM1", "1500.00", "true", "2026-01-20 10:00:00"),                 # correction 1,000 -> 1,500
        expense("CLM2", "8000.00", "true", "2026-01-21 10:00:00", op="DELETE"),    # withdrawn
        expense("CLM4", "2000.00", "true", "2026-01-22 10:00:00"),                 # late arrival
        expense("CLM5", "300.00", "true", "2026-01-23 10:00:00", category="MEALS"),
        expense("CLM5", "900.00", "true", "2026-01-23 10:00:00", category="MEALS"),  # conflicting duplicate
    ],
}


def run_batch(con, root: Path, batch_id: str) -> None:
    ingest.ingest_batch(con, root / batch_id)
    transform.transform_batch(con, batch_id, config.BATCHES[batch_id]["recorded_at"])
    gold.build_gold(con, batch_id)


@pytest.fixture
def mini(tmp_path):
    """A pipeline over the mini dataset, after batch 1 and batch 2."""
    root = tmp_path / "data"
    write_batch(root, "batch_1", MINI_BATCH_1)
    write_batch(root, "batch_2", MINI_BATCH_2)
    con = db.connect(tmp_path / "mini.duckdb")
    db.setup(con)
    run_batch(con, root, "batch_1")
    run_batch(con, root, "batch_2")
    yield con, root
    con.close()


@pytest.fixture(scope="session")
def full(tmp_path_factory):
    """The full generated dataset (seed 42), run through every stage once."""
    tmp = tmp_path_factory.mktemp("full")
    data_dir = tmp / "data"
    write_dataset(data_dir, seed=config.SEED, scale=1.0)
    con = db.connect(tmp / "full.duckdb")
    db.setup(con)
    evaluate.load_truth_labels(con, data_dir / "truth_labels.csv")
    for batch_id, meta in config.BATCHES.items():
        run_batch(con, data_dir, batch_id)
        evaluate.evaluate(con, meta["snapshot_id"])
    yield con, data_dir
    con.close()
