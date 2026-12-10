"""Policy rules in plain Python, with Decimal arithmetic.

This module is the reference implementation of the policy lab. The SQL scenario query
(src/pipeline/scenario.py) must agree with it; a test checks that on real data. It also
owns input validation, so the dashboard and the pipeline reject the same bad inputs.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import Iterable

TWO = Decimal("0.01")
HUNDRED = Decimal("100")


class PolicyValidationError(ValueError):
    """Raised when a policy parameter is missing, negative or out of range."""


def to_money(value, name: str) -> Decimal:
    try:
        d = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        raise PolicyValidationError(f"{name} must be a number, got {value!r}") from None
    if not d.is_finite():
        raise PolicyValidationError(f"{name} must be a finite number, got {value!r}")
    return d.quantize(TWO, rounding=ROUND_HALF_UP)


@dataclass(frozen=True)
class PolicyParams:
    """A proposed policy. cap applies to eligible approved claims; the approval threshold
    only flags claims for review and never reduces spend; discount_pct applies only to
    invoice lines marked discount_eligible."""

    cap: Decimal
    approval_threshold: Decimal
    discount_pct: Decimal = Decimal("0.00")
    policy_version: str = "custom"

    @classmethod
    def build(cls, cap, approval_threshold, discount_pct=0, policy_version="custom") -> "PolicyParams":
        cap_d = to_money(cap, "cap")
        thr_d = to_money(approval_threshold, "approval_threshold")
        disc_d = to_money(discount_pct, "discount_pct")
        if cap_d < 0:
            raise PolicyValidationError("cap must be zero or more")
        if thr_d < 0:
            raise PolicyValidationError("approval_threshold must be zero or more")
        if not (Decimal("0") <= disc_d <= HUNDRED):
            raise PolicyValidationError("discount_pct must be between 0 and 100")
        return cls(cap_d, thr_d, disc_d, str(policy_version))

    def to_json_dict(self) -> dict:
        return {k: (str(v) if isinstance(v, Decimal) else v) for k, v in asdict(self).items()}


def simulate_claim(amount: Decimal, eligible: bool, cap: Decimal) -> Decimal:
    """Modeled reimbursement for one approved claim: capped only if eligible."""
    return min(amount, cap) if eligible else amount


def discounted_line(amount: Decimal, eligible: bool, discount_pct: Decimal) -> Decimal:
    if not eligible:
        return amount
    return (amount * (HUNDRED - discount_pct) / HUNDRED).quantize(TWO, rounding=ROUND_HALF_UP)


def savings_rate(baseline: Decimal, simulated: Decimal) -> Decimal | None:
    """Savings as a percent of baseline. None (shown as N/A) when baseline is not positive."""
    if baseline is None or baseline <= 0:
        return None
    return ((baseline - simulated) / baseline * HUNDRED).quantize(TWO, rounding=ROUND_HALF_UP)


@dataclass
class ClaimTotals:
    claims: int
    baseline: Decimal
    simulated: Decimal
    savings: Decimal
    affected_claims: int
    review_flags: int

    @property
    def savings_rate(self) -> Decimal | None:
        return savings_rate(self.baseline, self.simulated)


def simulate_claims(claims: Iterable[tuple[Decimal, bool]], params: PolicyParams) -> ClaimTotals:
    """claims: (amount, eligible) for approved claims in the frozen population."""
    n = affected = flags = 0
    baseline = simulated = Decimal("0.00")
    for amount, eligible in claims:
        sim = simulate_claim(amount, eligible, params.cap)
        n += 1
        baseline += amount
        simulated += sim
        affected += sim < amount
        flags += amount > params.approval_threshold
    return ClaimTotals(n, baseline, simulated, baseline - simulated, affected, flags)
