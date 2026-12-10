"""Generate ChronoAudit's synthetic enterprise dataset.

Two batches of CSV files are written to data/:
  batch_1/  the initial extract (dimensions, contracts, invoice lines, payments, expenses)
  batch_2/  a later extract: historical corrections, deletions, late-arriving records,
            in-batch duplicates and conflicting duplicates
  truth_labels.csv  every injected anomaly with its expected amount. Used ONLY for
                    evaluation; detection code never reads it.

Everything is driven by one seeded random generator, so the same seed always produces
byte-identical files. Money is handled as Decimal and written with two decimals.

Usage:
    python -m src.generate_data              # full size (about 10k invoice lines)
    python -m src.generate_data --scale 0.1  # small dataset for a first run
"""
from __future__ import annotations

import argparse
import csv
import json
import random
import shutil
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

from faker import Faker

from src import config

TWO = Decimal("0.01")
YEAR_START = date(2025, 1, 1)
YEAR_END = date(2025, 12, 31)

DEPARTMENTS = [
    "Finance", "Human Resources", "IT", "Procurement", "Sales", "Marketing", "Operations",
    "Legal", "Customer Support", "R&D", "Facilities", "Logistics", "Internal Audit",
    "Treasury", "Risk & Compliance", "Product", "Data & Analytics", "Corporate Strategy",
    "Administration", "Quality Assurance",
]

PRODUCT_CATALOG = {
    # category: (price range in INR, items)
    "IT Hardware": ((8_000, 90_000), [
        "Laptop", "Monitor 27in", "Docking Station", "Network Switch", "Wireless Access Point",
        "Desktop Workstation", "Rack Server Blade", "UPS Unit", "Conference Camera", "Tablet",
    ]),
    "Software Licences": ((2_000, 40_000), [
        "Office Suite Seat", "Design Tool Seat", "Antivirus Seat", "BI Tool Seat",
        "Project Tool Seat", "Database Licence", "Backup Licence", "VPN Seat",
        "Code Repository Seat", "Ticketing Seat",
    ]),
    "Office Supplies": ((50, 2_500), [
        "A4 Paper Ream", "Toner Cartridge", "Notebook Pack", "Pen Box", "Stapler",
        "File Folder Pack", "Whiteboard Marker Set", "Desk Organiser", "Label Roll", "Envelope Pack",
    ]),
    "Facilities": ((500, 25_000), [
        "Office Chair", "Standing Desk", "Air Purifier", "Water Dispenser", "Filing Cabinet",
        "LED Panel", "Cleaning Service Visit", "Pest Control Visit", "HVAC Service Visit",
        "Security Guard Shift",
    ]),
    "Logistics": ((300, 15_000), [
        "Courier Parcel", "Pallet Freight", "Same-day Delivery", "Warehouse Storage Day",
        "Packing Material Kit", "Cold-chain Box", "Forklift Hire Hour", "Container Haulage",
        "Customs Clearance", "Last-mile Delivery",
    ]),
    "Professional Services": ((5_000, 60_000), [
        "Consulting Hour", "Legal Review Hour", "Audit Support Day", "Training Day",
        "Translation Page Set", "Recruitment Fee", "Tax Advisory Hour", "Valuation Report",
        "Architecture Review Day", "Data Migration Day",
    ]),
}

EXPENSE_CATEGORIES = {
    # category: (weight, amount range INR, probability the claim is policy-eligible)
    "TRAVEL": (0.34, (1_500, 25_000), 0.95),
    "LODGING": (0.22, (2_000, 20_000), 0.95),
    "MEALS": (0.24, (200, 3_000), 0.80),
    "SUPPLIES": (0.10, (300, 8_000), 0.60),
    "TRAINING": (0.10, (2_000, 40_000), 0.50),
}

POLICIES = [
    # policy_id, version, effective_date, cap, approval_threshold, discount_pct, status, description
    ("POL-EXP", 1, "2025-01-01", "10000.00", "15000.00", "0.00", "RETIRED", "Original expense policy"),
    ("POL-EXP", 2, "2025-07-01", "7500.00", "10000.00", "2.00", "ACTIVE", "Mid-year tightening"),
    ("POL-EXP", 3, "2026-04-01", "5000.00", "10000.00", "3.00", "PROPOSED", "Proposed travel cap"),
]


def money(value) -> Decimal:
    return Decimal(value).quantize(TWO, rounding=ROUND_HALF_UP)


def fmt_date(d: date) -> str:
    return d.isoformat()


def fmt_ts(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%d %H:%M:%S")


@dataclass
class Invoice:
    vendor_id: str
    department_id: str
    invoice_date: date
    lines: list = field(default_factory=list)  # dicts with product_id, qty, unit_price, ...
    invoice_id: str = ""
    kind: str = "normal"  # normal | no_contract | expired | fuzzy_copy | late

    @property
    def total(self) -> Decimal:
        return sum((ln["qty"] * ln["unit_price"] for ln in self.lines), Decimal("0.00"))


class Generator:
    def __init__(self, seed: int = config.SEED, scale: float = 1.0):
        self.seed = seed
        self.scale = scale
        self.rng = random.Random(seed)
        self.fake = Faker("en_IN")
        self.fake.seed_instance(seed)
        self.labels: list[dict] = []
        self.n = self._counts(scale)

    # ------------------------------------------------------------------ sizing
    @staticmethod
    def _counts(scale: float) -> dict:
        def s(x: int, floor: int = 1) -> int:
            return max(floor, round(x * scale))

        return {
            "vendors": s(100, 10),
            "employees": s(400, 20),
            "normal_contracts": s(475, 20),
            "expired_pairs": s(15),
            "overlap_pairs": s(5),
            "no_contract_pairs": s(15),
            "invoice_lines": s(10_000, 200),
            "payments": s(8_000, 160),
            "expenses": s(5_000, 100),
            "overpriced": s(100),
            "exact_dup": s(40),
            "fuzzy_dup": s(30),
            "equal_installments": s(10),
            "malformed_lines": s(15),
            "malformed_payments": s(15),
            "malformed_expenses": s(20),
            "expense_amount_corrections": s(12),
            "expense_status_corrections": s(3),
            "line_corrections": s(5),
            "deletions": s(3),
            "late_expenses": s(150),
            "late_lines": s(75),
            "in_batch_dup_rows": s(5),
            "conflicting_pairs": s(2),
        }

    def label(self, anomaly_type: str, table: str, source_id: str, amount, batch: str, note: str = ""):
        self.labels.append({
            "label_id": f"T{len(self.labels) + 1:05d}",
            "anomaly_type": anomaly_type,
            "source_table": table,
            "source_id": source_id,
            "expected_amount": str(money(amount)),
            "batch_id": batch,
            "note": note,
        })

    def rand_date(self, start: date, end: date) -> date:
        return start + timedelta(days=self.rng.randint(0, (end - start).days))

    def rand_time(self, d: date) -> datetime:
        return datetime(d.year, d.month, d.day, self.rng.randint(8, 19), self.rng.choice((0, 15, 30, 45)))

    # ------------------------------------------------------------ dimensions
    def build_dimensions(self):
        self.departments = [
            {"department_id": f"D{i:03d}", "name": name} for i, name in enumerate(DEPARTMENTS, 1)
        ]
        dept_ids = [d["department_id"] for d in self.departments]

        self.vendors = []
        for i in range(1, self.n["vendors"] + 1):
            name = self.fake.unique.company()
            self.vendors.append({
                "vendor_id": f"V{i:04d}",
                "name": name,
                "status": "ACTIVE" if self.rng.random() < 0.9 else "INACTIVE",
                # Each vendor writes its own bill numbers; the prefix mimics that.
                "_prefix": "".join(ch for ch in name.upper() if ch.isalpha())[:3] or "VND",
            })

        self.products = []
        i = 1
        for category, ((lo, hi), items) in PRODUCT_CATALOG.items():
            for item in items:
                self.products.append({
                    "product_id": f"P{i:03d}",
                    "name": item,
                    "category": category,
                    "list_price": money(self.rng.uniform(lo, hi)),
                })
                i += 1

        self.employees = [
            {"employee_id": f"E{i:04d}", "department_id": self.rng.choice(dept_ids)}
            for i in range(1, self.n["employees"] + 1)
        ]
        self.policies = [
            {"policy_id": p[0], "version": p[1], "effective_date": p[2], "cap": p[3],
             "approval_threshold": p[4], "discount_pct": p[5], "status": p[6], "description": p[7]}
            for p in POLICIES
        ]

    # ------------------------------------------------------------- contracts
    def build_contracts(self):
        pairs = [(v["vendor_id"], p["product_id"]) for v in self.vendors for p in self.products]
        self.rng.shuffle(pairs)
        n = self.n
        cursor = 0

        def take(k):
            nonlocal cursor
            chunk = pairs[cursor:cursor + k]
            cursor += k
            return chunk

        self.normal_pairs = take(n["normal_contracts"])
        self.expired_pairs = take(n["expired_pairs"])
        overlap_pairs = take(n["overlap_pairs"])
        self.no_contract_pairs = take(n["no_contract_pairs"])

        price_of = {p["product_id"]: p["list_price"] for p in self.products}
        self.contracts = []
        self.agreed = {}  # (vendor, product) -> agreed price, for valid contracts only

        def add(vendor_id, product_id, start, end, price):
            cid = f"C{len(self.contracts) + 1:05d}"
            self.contracts.append({
                "contract_id": cid, "vendor_id": vendor_id, "product_id": product_id,
                "start_date": fmt_date(start), "end_date": fmt_date(end),
                "agreed_price": str(price), "currency": config.CURRENCY,
            })
            return cid

        for vendor_id, product_id in self.normal_pairs:
            price = money(price_of[product_id] * Decimal(str(self.rng.uniform(0.85, 1.0))))
            start = self.rand_date(date(2024, 1, 1), date(2024, 12, 31))
            end = self.rand_date(date(2026, 1, 1), date(2026, 12, 31))
            add(vendor_id, product_id, start, end, price)
            self.agreed[(vendor_id, product_id)] = price

        self.expired_end = {}
        for vendor_id, product_id in self.expired_pairs:
            price = money(price_of[product_id] * Decimal(str(self.rng.uniform(0.85, 1.0))))
            end = self.rand_date(date(2025, 2, 1), date(2025, 4, 30))
            add(vendor_id, product_id, self.rand_date(date(2024, 1, 1), date(2024, 6, 30)), end, price)
            self.expired_end[(vendor_id, product_id)] = end

        # Two contracts for the same vendor/product whose periods overlap. The pipeline must
        # quarantine both rather than pick one silently. No invoices use these pairs.
        for vendor_id, product_id in overlap_pairs:
            price = money(price_of[product_id] * Decimal("0.9"))
            a = add(vendor_id, product_id, date(2024, 1, 1), date(2026, 6, 30), price)
            b = add(vendor_id, product_id, date(2025, 6, 1), date(2026, 12, 31), money(price * Decimal("0.95")))
            for cid in (a, b):
                self.label("OVERLAPPING_CONTRACT", "contracts", cid, 0, "batch_1", "overlaps another contract")

    # -------------------------------------------------------------- invoices
    def _normal_line(self, vendor_id, product_id):
        agreed = self.agreed[(vendor_id, product_id)]
        # Most lines bill exactly the agreed price; some vendors bill slightly below it.
        unit = agreed if self.rng.random() < 0.9 else money(agreed * Decimal(str(self.rng.uniform(0.95, 0.999))))
        qty = self.rng.choice([1, 1, 2, 3, 5, 10, 12, 20, 25, 50, 100, 150, 200])
        return {"product_id": product_id, "qty": qty, "unit_price": unit,
                "discount_eligible": self.rng.random() < 0.3}

    def build_invoices(self):
        n = self.n
        dept_ids = [d["department_id"] for d in self.departments]
        pairs_by_vendor: dict[str, list[str]] = {}
        for vendor_id, product_id in self.normal_pairs:
            pairs_by_vendor.setdefault(vendor_id, []).append(product_id)
        vendors_with_contracts = sorted(pairs_by_vendor)

        # Lines added later: one copied line per fuzzy duplicate, the Rule 3 lines, malformed rows.
        fixed_lines = n["fuzzy_dup"] + n["no_contract_pairs"] + n["expired_pairs"] + n["malformed_lines"]
        target_normal = n["invoice_lines"] - fixed_lines

        invoices: list[Invoice] = []
        line_count = 0
        while line_count < target_normal:
            vendor_id = self.rng.choice(vendors_with_contracts)
            products = pairs_by_vendor[vendor_id]
            k = min(self.rng.choice([1, 1, 2, 2, 3]), len(products), target_normal - line_count)
            inv = Invoice(vendor_id, self.rng.choice(dept_ids), self.rand_date(YEAR_START, date(2025, 12, 5)))
            for product_id in self.rng.sample(products, k):
                inv.lines.append(self._normal_line(vendor_id, product_id))
            invoices.append(inv)
            line_count += k

        # Lines with no agreement, or billed after the agreement expired (Rule 3 exposure).
        price_of = {p["product_id"]: p["list_price"] for p in self.products}
        for kind, pair_list in (("no_contract", self.no_contract_pairs), ("expired", self.expired_pairs)):
            for vendor_id, product_id in pair_list:
                if kind == "expired":
                    d = self.rand_date(self.expired_end[(vendor_id, product_id)] + timedelta(days=30), date(2025, 12, 5))
                else:
                    d = self.rand_date(YEAR_START, date(2025, 12, 5))
                inv = Invoice(vendor_id, self.rng.choice(dept_ids), d, kind=kind)
                inv.lines.append({"product_id": product_id, "qty": self.rng.choice([1, 2, 5, 10, 20]),
                                  "unit_price": price_of[product_id], "discount_eligible": False})
                invoices.append(inv)

        # Stable IDs in business-date order, so IDs do not reveal which rows are anomalies.
        self.rng.shuffle(invoices)
        invoices.sort(key=lambda x: x.invoice_date)
        self.next_line = 1
        for i, inv in enumerate(invoices, 1):
            inv.invoice_id = f"INV{i:06d}"
            self._assign_line_ids(inv)
        self.next_invoice = len(invoices) + 1
        self.invoices = invoices

        for inv in invoices:
            if inv.kind in ("no_contract", "expired"):
                ln = inv.lines[0]
                self.label("NO_CONTRACT" if inv.kind == "no_contract" else "EXPIRED_CONTRACT",
                           "invoice_lines", ln["line_id"], ln["qty"] * ln["unit_price"], "batch_1",
                           f"{inv.vendor_id}/{ln['product_id']} on {inv.invoice_date}")

    def _assign_line_ids(self, inv: Invoice):
        for ln in inv.lines:
            ln["line_id"] = f"L{self.next_line:06d}"
            self.next_line += 1

    def pick_anomaly_invoices(self):
        n = self.n
        normal = [inv for inv in self.invoices if inv.kind == "normal"]
        single = [inv for inv in normal if len(inv.lines) == 1]
        # Fuzzy-duplicate originals: single-line invoices, billed at contract price.
        self.fuzzy_originals = self.rng.sample(single, n["fuzzy_dup"])
        reserved = {inv.invoice_id for inv in self.fuzzy_originals}

        candidates = [(inv, ln) for inv in normal if inv.invoice_id not in reserved for ln in inv.lines]
        for inv, ln in self.rng.sample(candidates, n["overpriced"]):
            agreed = self.agreed[(inv.vendor_id, ln["product_id"])]
            ln["unit_price"] = money(agreed * Decimal(str(1 + self.rng.uniform(0.02, 0.15))))
            if ln["unit_price"] <= agreed:
                ln["unit_price"] = agreed + TWO
            ln["overpriced"] = True
            self.label("OVERPRICED_LINE", "invoice_lines", ln["line_id"],
                       (ln["unit_price"] - agreed) * ln["qty"], "batch_1",
                       f"billed {ln['unit_price']} vs agreed {agreed} x {ln['qty']}")

    # -------------------------------------------------------------- payments
    def _ref(self, vendor_id: str, refno: int) -> str:
        prefix = self.vendor_prefix[vendor_id]
        return f"{prefix}-{refno}"

    def build_payments(self):
        n = self.n
        self.vendor_prefix = {v["vendor_id"]: v["_prefix"] for v in self.vendors}
        refnos = self.rng.sample(range(10_000, 99_999), len(self.invoices) + n["late_lines"] + 10)
        self.refno_of = {}
        payments = []

        def pay(inv, amount, paid_at, reference, status="SETTLED", tag=""):
            p = {"invoice_id": inv.invoice_id, "vendor_id": inv.vendor_id, "amount": amount,
                 "paid_at": paid_at, "reference": reference, "status": status, "_tag": tag}
            payments.append(p)
            return p

        def status():
            r = self.rng.random()
            return "SETTLED" if r < 0.96 else ("PENDING" if r < 0.99 else "FAILED")

        fuzzy_ids = {inv.invoice_id for inv in self.fuzzy_originals}
        first_payment = {}
        for i, inv in enumerate(self.invoices):
            self.refno_of[inv.invoice_id] = refnos[i]
            paid = self.rand_time(inv.invoice_date + timedelta(days=self.rng.randint(15, 60)))
            st = "SETTLED" if inv.invoice_id in fuzzy_ids else status()
            first_payment[inv.invoice_id] = pay(inv, inv.total, paid, self._ref(inv.vendor_id, refnos[i]), st)
        self._spare_refnos = refnos[len(self.invoices):]

        # Exact duplicates: the same settlement recorded twice.
        eligible = [inv for inv in self.invoices if inv.invoice_id not in fuzzy_ids
                    and first_payment[inv.invoice_id]["status"] == "SETTLED"]
        dup_sources = self.rng.sample(eligible, n["exact_dup"])
        dup_ids = {inv.invoice_id for inv in dup_sources}
        for inv in dup_sources:
            orig = first_payment[inv.invoice_id]
            pay(inv, orig["amount"], orig["paid_at"] + timedelta(days=self.rng.randint(1, 10)),
                orig["reference"], "SETTLED", tag="exact_dup")

        # Fuzzy duplicates: the vendor's bill was keyed in again as a new invoice with a
        # differently formatted number, and paid a second time.
        for inv in self.fuzzy_originals:
            orig = first_payment[inv.invoice_id]
            copy = Invoice(inv.vendor_id, inv.department_id,
                           inv.invoice_date + timedelta(days=self.rng.randint(2, 10)), kind="fuzzy_copy")
            copy.invoice_id = f"INV{self.next_invoice:06d}"
            self.next_invoice += 1
            copy.lines = [dict(inv.lines[0])]
            self._assign_line_ids(copy)
            self.invoices.append(copy)
            ref = self._fuzz_reference(orig["reference"])
            pay(copy, orig["amount"], orig["paid_at"] + timedelta(days=self.rng.randint(3, 25)),
                ref, "SETTLED", tag="fuzzy_dup")

        # Installments: some invoices are paid in two or three unequal parts. A few are paid
        # in two EQUAL halves, which Rule 2a will flag; they are legitimate (false positives).
        base_count = len(payments) + n["malformed_payments"]
        extra_needed = max(0, n["payments"] - base_count)
        splittable = [inv for inv in self.invoices if inv.kind in ("normal", "no_contract", "expired")
                      and inv.invoice_id not in dup_ids and inv.invoice_id not in fuzzy_ids
                      and first_payment[inv.invoice_id]["status"] == "SETTLED"]
        self.rng.shuffle(splittable)
        equal_done = 0
        for inv in splittable:
            if extra_needed <= 0:
                break
            orig = first_payment[inv.invoice_id]
            total = orig["amount"]
            cents = int(total * 100)
            if equal_done < n["equal_installments"] and cents % 2 == 0 and cents >= 200:
                parts = [money(total / 2), money(total / 2)]
                equal_done += 1
            else:
                k = 3 if extra_needed >= 2 and self.rng.random() < 0.3 else 2
                cuts = sorted(self.rng.sample(range(15, 85), k - 1))
                fracs = [b - a for a, b in zip([0] + cuts, cuts + [100])]
                parts = [money(total * Decimal(f) / 100) for f in fracs[:-1]]
                parts.append(total - sum(parts))
                if len(set(parts)) < len(parts) or min(parts) <= 0:
                    continue
            orig["amount"] = parts[0]
            orig["reference"] = f"{orig['reference']}/1"
            for j, part in enumerate(parts[1:], 2):
                pay(inv, part, orig["paid_at"] + timedelta(days=30 * (j - 1)),
                    orig["reference"].rsplit("/", 1)[0] + f"/{j}", "SETTLED")
            extra_needed -= len(parts) - 1

        payments.sort(key=lambda p: (p["paid_at"], p["invoice_id"], p["_tag"]))
        for i, p in enumerate(payments, 1):
            p["payment_id"] = f"PAY{i:06d}"
            if p["_tag"] == "exact_dup":
                self.label("EXACT_DUPLICATE_PAYMENT", "payments", p["payment_id"], p["amount"], "batch_1",
                           f"repeat settlement of {p['invoice_id']}")
            elif p["_tag"] == "fuzzy_dup":
                self.label("FUZZY_DUPLICATE_PAYMENT", "payments", p["payment_id"], p["amount"], "batch_1",
                           f"bill re-keyed as {p['invoice_id']} with reference {p['reference']}")
        self.payments = payments
        self.next_payment = len(payments) + 1

    def _fuzz_reference(self, ref: str) -> str:
        prefix, num = ref.split("-", 1)
        style = self.rng.randrange(6)
        if style == 0:
            return f"{prefix}{num}"
        if style == 1:
            return f"{prefix.lower()}-0{num}"
        if style == 2:
            return f"{prefix}/{num}"
        if style == 3:
            return f"{num}-{prefix}"
        if style == 4:
            return f"{prefix} {num}"
        # A typing error: two adjacent digits swapped. Only edit distance can catch this.
        digits = list(num)
        j = self.rng.randrange(len(digits) - 1)
        while digits[j] == digits[j + 1]:
            j = (j + 1) % (len(digits) - 1)
        digits[j], digits[j + 1] = digits[j + 1], digits[j]
        return f"{prefix}-{''.join(digits)}"

    # -------------------------------------------------------------- expenses
    def _expense(self, claim_no: int, claim_date: date | None = None) -> dict:
        emp = self.rng.choice(self.employees)
        cats = list(EXPENSE_CATEGORIES)
        cat = self.rng.choices(cats, weights=[EXPENSE_CATEGORIES[c][0] for c in cats])[0]
        _, (lo, hi), p_eligible = EXPENSE_CATEGORIES[cat]
        d = claim_date or self.rand_date(YEAR_START, YEAR_END)
        r = self.rng.random()
        return {
            "claim_id": f"CLM{claim_no:05d}",
            "employee_id": emp["employee_id"],
            "department_id": emp["department_id"],
            "category": cat,
            "claim_date": d,
            "amount": money(round(self.rng.uniform(lo, hi))),
            "eligible": self.rng.random() < p_eligible,
            "status": "APPROVED" if r < 0.85 else ("REJECTED" if r < 0.93 else "PENDING"),
            "source_updated_at": self.rand_time(d + timedelta(days=self.rng.randint(1, 20))),
            "op": "UPSERT",
        }

    def build_expenses(self):
        n = self.n
        count = n["expenses"] - n["malformed_expenses"]
        self.expenses = [self._expense(i) for i in range(1, count + 1)]
        # A known fixture for the time machine: ₹1,000 corrected to ₹1,500 in batch 2.
        fixture = self.expenses[0]
        fixture.update(category="TRAVEL", amount=Decimal("1000.00"), status="APPROVED", eligible=True)
        self.next_claim = count + 1

    # ------------------------------------------------------------- malformed
    def malformed_rows(self):
        n = self.n
        bad_lines, bad_payments, bad_expenses = [], [], []
        vendor = self.normal_pairs[0][0]
        product = self.normal_pairs[0][1]
        line_defects = [
            ("line_id", "", "MISSING_KEY"), ("invoice_date", "2025-02-30", "INVALID_DATE"),
            ("qty", "-5", "NONPOSITIVE_QTY"), ("unit_price", "N/A", "INVALID_AMOUNT"),
            ("currency", "USD", "INVALID_CURRENCY"), ("vendor_id", "V9999", "ORPHAN_VENDOR"),
        ]
        for i in range(n["malformed_lines"]):
            col, val, reason = line_defects[i % len(line_defects)]
            row = {"line_id": f"L{self.next_line:06d}", "invoice_id": f"INV{self.next_invoice:06d}",
                   "vendor_id": vendor, "product_id": product, "department_id": "D001",
                   "invoice_date": "2025-06-15", "qty": "3", "unit_price": "1000.00",
                   "currency": config.CURRENCY, "discount_eligible": "false",
                   "source_updated_at": "2025-06-16 10:00:00"}
            self.next_line += 1
            self.next_invoice += 1
            sid = row["line_id"]
            row[col] = val
            bad_lines.append(row)
            self.label("MALFORMED_ROW", "invoice_lines", sid, 0, "batch_1", reason)

        pay_defects = [
            ("payment_id", "", "MISSING_KEY"), ("invoice_id", "INV999999", "ORPHAN_INVOICE"),
            ("amount", "-500.00", "NEGATIVE_AMOUNT"), ("paid_at", "not-a-date", "INVALID_DATE"),
            ("amount", "12,34x", "INVALID_AMOUNT"),
        ]
        some_invoice = self.invoices[0]
        for i in range(n["malformed_payments"]):
            col, val, reason = pay_defects[i % len(pay_defects)]
            row = {"payment_id": f"PAY{self.next_payment:06d}", "invoice_id": some_invoice.invoice_id,
                   "vendor_id": some_invoice.vendor_id, "amount": "2500.00",
                   "paid_at": "2025-07-01 11:00:00", "reference": f"BAD-{i}", "status": "SETTLED",
                   "source_updated_at": "2025-07-01 11:00:00"}
            self.next_payment += 1
            sid = row["payment_id"]
            row[col] = val
            bad_payments.append(row)
            self.label("MALFORMED_ROW", "payments", sid, 0, "batch_1", reason)

        exp_defects = [
            ("claim_id", "", "MISSING_KEY"), ("amount", "abc", "INVALID_AMOUNT"),
            ("amount", "-250.00", "NEGATIVE_AMOUNT"), ("claim_date", "2025-13-45", "INVALID_DATE"),
            ("department_id", "D999", "ORPHAN_DEPARTMENT"),
        ]
        for i in range(n["malformed_expenses"]):
            col, val, reason = exp_defects[i % len(exp_defects)]
            row = self._expense_row(self._expense(self.next_claim))
            self.next_claim += 1
            sid = row["claim_id"]
            row[col] = val
            bad_expenses.append(row)
            self.label("MALFORMED_ROW", "expenses", sid, 0, "batch_1", reason)
        return bad_lines, bad_payments, bad_expenses

    # ---------------------------------------------------------------- batch 2
    def build_batch_2(self):
        n = self.n
        b2_expenses, b2_lines, b2_payments = [], [], []
        recorded = datetime.fromisoformat(config.BATCHES["batch_2"]["recorded_at"])

        def correction_time():
            return recorded - timedelta(days=self.rng.randint(2, 20), hours=self.rng.randint(0, 8))

        approved = [e for e in self.expenses[1:] if e["status"] == "APPROVED"]
        chosen = self.rng.sample(approved, n["expense_amount_corrections"] - 1
                                 + n["expense_status_corrections"] + n["deletions"])
        amount_fix = [self.expenses[0]] + chosen[:n["expense_amount_corrections"] - 1]
        status_fix = chosen[len(amount_fix) - 1:len(amount_fix) - 1 + n["expense_status_corrections"]]
        deletions = chosen[len(amount_fix) - 1 + n["expense_status_corrections"]:]

        for e in amount_fix:
            new = dict(e)
            new["amount"] = Decimal("1500.00") if e is self.expenses[0] else money(
                e["amount"] * Decimal(str(self.rng.choice([0.8, 0.9, 1.1, 1.25, 1.5]))))
            new["source_updated_at"] = correction_time()
            b2_expenses.append(new)
            self.label("HISTORICAL_CORRECTION", "expenses", e["claim_id"], new["amount"] - e["amount"],
                       "batch_2", f"amount {e['amount']} -> {new['amount']}")
        for e in status_fix:
            new = dict(e, status="REJECTED", source_updated_at=correction_time())
            b2_expenses.append(new)
            self.label("HISTORICAL_CORRECTION", "expenses", e["claim_id"], 0, "batch_2",
                       "status APPROVED -> REJECTED")
        for e in deletions:
            b2_expenses.append(dict(e, op="DELETE", source_updated_at=correction_time()))
            self.label("RECORD_DELETED", "expenses", e["claim_id"], -e["amount"], "batch_2",
                       "claim withdrawn at source")

        # Late-arriving claims: business dates in 2025, first seen by the platform in batch 2.
        late = [self._expense(self.next_claim + i, self.rand_date(date(2025, 9, 1), YEAR_END))
                for i in range(n["late_expenses"])]
        self.next_claim += n["late_expenses"]
        for e in late:
            e["source_updated_at"] = correction_time()
        b2_expenses.extend(late)
        # The same row delivered twice in one extract: dedup drops the copy silently.
        b2_expenses.extend(dict(e) for e in late[:n["in_batch_dup_rows"]])
        # Two different rows with the same key and the same update time: no safe winner,
        # so the pipeline quarantines both.
        for _ in range(n["conflicting_pairs"]):
            a = self._expense(self.next_claim)
            self.next_claim += 1
            a["source_updated_at"] = correction_time()
            b = dict(a, amount=a["amount"] + Decimal("750.00"))
            b2_expenses.extend([a, b])
            self.label("CONFLICTING_DUPLICATE", "expenses", a["claim_id"], 0, "batch_2",
                       "two versions with the same source_updated_at")

        # Invoice line quantity corrections on ordinary lines.
        ordinary = [(inv, ln) for inv in self.invoices if inv.kind == "normal"
                    for ln in inv.lines if not ln.get("overpriced")]
        for inv, ln in self.rng.sample(ordinary, n["line_corrections"]):
            new_qty = ln["qty"] + self.rng.choice([-1, 1, 2, 5]) if ln["qty"] > 1 else ln["qty"] + 1
            row = self._line_row(inv, dict(ln, qty=new_qty))
            row["source_updated_at"] = fmt_ts(correction_time())
            b2_lines.append(row)
            self.label("HISTORICAL_CORRECTION", "invoice_lines", ln["line_id"],
                       (new_qty - ln["qty"]) * ln["unit_price"], "batch_2", f"qty {ln['qty']} -> {new_qty}")

        # Late-arriving invoices (clean) and their payments.
        dept_ids = [d["department_id"] for d in self.departments]
        late_invoices = []
        for _ in range(n["late_lines"]):
            vendor_id, product_id = self.rng.choice(self.normal_pairs)
            inv = Invoice(vendor_id, self.rng.choice(dept_ids), self.rand_date(date(2025, 10, 1), date(2025, 12, 20)),
                          kind="late")
            inv.invoice_id = f"INV{self.next_invoice:06d}"
            self.next_invoice += 1
            inv.lines.append(self._normal_line(vendor_id, product_id))
            self._assign_line_ids(inv)
            late_invoices.append(inv)
            b2_lines.append(self._line_row(inv, inv.lines[0]))
        late_pay = []
        for inv, refno in zip(late_invoices, self._spare_refnos):
            late_pay.append({"invoice_id": inv.invoice_id, "vendor_id": inv.vendor_id, "amount": inv.total,
                             "paid_at": self.rand_time(inv.invoice_date + timedelta(days=self.rng.randint(10, 40))),
                             "reference": self._ref(inv.vendor_id, refno), "status": "SETTLED"})
        late_pay.sort(key=lambda p: (p["paid_at"], p["invoice_id"]))
        for p in late_pay:
            p["payment_id"] = f"PAY{self.next_payment:06d}"
            self.next_payment += 1
            b2_payments.append(self._payment_row(p))

        return ([self._expense_row(e) for e in b2_expenses], b2_lines, b2_payments)

    # ------------------------------------------------------------ row format
    @staticmethod
    def _expense_row(e: dict) -> dict:
        return {
            "claim_id": e["claim_id"], "employee_id": e["employee_id"], "department_id": e["department_id"],
            "category": e["category"], "claim_date": fmt_date(e["claim_date"]), "amount": str(e["amount"]),
            "eligible": str(e["eligible"]).lower(), "status": e["status"],
            "source_updated_at": fmt_ts(e["source_updated_at"]), "op": e["op"],
        }

    @staticmethod
    def _line_row(inv: Invoice, ln: dict) -> dict:
        return {
            "line_id": ln["line_id"], "invoice_id": inv.invoice_id, "vendor_id": inv.vendor_id,
            "product_id": ln["product_id"], "department_id": inv.department_id,
            "invoice_date": fmt_date(inv.invoice_date), "qty": str(ln["qty"]),
            "unit_price": str(ln["unit_price"]), "currency": config.CURRENCY,
            "discount_eligible": str(ln["discount_eligible"]).lower(),
            "source_updated_at": fmt_ts(datetime.combine(inv.invoice_date, datetime.min.time()) + timedelta(hours=9)),
        }

    @staticmethod
    def _payment_row(p: dict) -> dict:
        return {
            "payment_id": p["payment_id"], "invoice_id": p["invoice_id"], "vendor_id": p["vendor_id"],
            "amount": str(p["amount"]), "paid_at": fmt_ts(p["paid_at"]), "reference": p["reference"],
            "status": p["status"], "source_updated_at": fmt_ts(p["paid_at"]),
        }

    # ------------------------------------------------------------------- run
    def generate(self) -> dict:
        self.build_dimensions()
        self.build_contracts()
        self.build_invoices()
        self.pick_anomaly_invoices()
        self.build_payments()
        self.build_expenses()
        bad_lines, bad_payments, bad_expenses = self.malformed_rows()

        lines = [self._line_row(inv, ln) for inv in self.invoices for ln in inv.lines] + bad_lines
        payments = [self._payment_row(p) for p in self.payments] + bad_payments
        expenses = [self._expense_row(e) for e in self.expenses] + bad_expenses
        b2_expenses, b2_lines, b2_payments = self.build_batch_2()

        batch_1 = {
            "departments": self.departments,
            "vendors": [{k: v for k, v in r.items() if not k.startswith("_")} for r in self.vendors],
            "products": [dict(r, list_price=str(r["list_price"])) for r in self.products],
            "policies": self.policies,
            "contracts": self.contracts,
            "invoice_lines": lines,
            "payments": payments,
            "expenses": expenses,
        }
        batch_2 = {"invoice_lines": b2_lines, "payments": b2_payments, "expenses": b2_expenses}
        return {"batch_1": batch_1, "batch_2": batch_2, "truth_labels": self.labels}


def write_csv(path: Path, rows: list[dict]):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def write_dataset(out_dir: Path, seed: int = config.SEED, scale: float = 1.0) -> dict:
    data = Generator(seed=seed, scale=scale).generate()
    for batch_id in ("batch_1", "batch_2"):
        batch_dir = out_dir / batch_id
        if batch_dir.exists():
            shutil.rmtree(batch_dir)
        counts = {}
        for entity, rows in data[batch_id].items():
            write_csv(batch_dir / f"{entity}.csv", rows)
            counts[entity] = len(rows)
        meta = {"batch_id": batch_id, "recorded_at": config.BATCHES[batch_id]["recorded_at"],
                "seed": seed, "scale": scale, "row_counts": counts}
        (batch_dir / "_batch.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    write_csv(out_dir / "truth_labels.csv", data["truth_labels"])
    return data


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--seed", type=int, default=config.SEED)
    parser.add_argument("--scale", type=float, default=1.0)
    parser.add_argument("--out", type=Path, default=config.DATA_DIR)
    args = parser.parse_args()

    data = write_dataset(args.out, args.seed, args.scale)
    print(f"Wrote synthetic dataset to {args.out} (seed={args.seed}, scale={args.scale})")
    for batch_id in ("batch_1", "batch_2"):
        print(f"  {batch_id}: " + ", ".join(f"{k}={len(v)}" for k, v in data[batch_id].items()))
    by_type: dict[str, int] = {}
    for lbl in data["truth_labels"]:
        by_type[lbl["anomaly_type"]] = by_type.get(lbl["anomaly_type"], 0) + 1
    print("  truth_labels: " + ", ".join(f"{k}={v}" for k, v in sorted(by_type.items())))


if __name__ == "__main__":
    main()
