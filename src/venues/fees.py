"""Quadratic prediction-market fees shared by venues.

Kalshi and Polymarket both charge takers ``C × rate × (P × (1 − P))^exponent``
and differ only in rate, rounding and maker treatment:

- Kalshi rounds each order's fee up to the cent; its per-market rates live in
  ``src/utils/fee_schedule.py`` and are applied by ``FeeCalculator``.
- Polymarket rounds to 5 decimals with a 0.00001 USDC minimum and never charges
  makers (https://docs.polymarket.com/trading/fees). Each Gamma market carries
  ``feesEnabled`` and a ``feeSchedule`` such as
  ``{"exponent": 1, "rate": 0.05, "takerOnly": true, "rebateRate": 0.15}``.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import ROUND_CEILING, ROUND_HALF_UP, Decimal
from typing import Any, Mapping, Optional

POLYMARKET_FEE_QUANTUM = Decimal("0.00001")
CENT = Decimal("0.01")


@dataclass(frozen=True)
class QuadraticFeeModel:
    """``fee = C × rate × (P × (1 − P))^exponent`` with venue rounding."""

    rate: float
    exponent: float = 1.0
    maker_share: float = 0.0
    rounding: str = "polymarket"  # "polymarket" (5 dp) | "cent_up" (Kalshi)

    def order_fee(self, price: float, size: float, *, maker: bool = False) -> float:
        if size <= 0 or not 0 < price < 1:
            return 0.0
        rate = self.rate * (self.maker_share if maker else 1.0)
        if rate <= 0:
            return 0.0
        raw = Decimal(str(size)) * Decimal(str(rate)) * Decimal(str((price * (1 - price)) ** self.exponent))
        if self.rounding == "cent_up":
            return float(raw.quantize(CENT, rounding=ROUND_CEILING))
        fee = raw.quantize(POLYMARKET_FEE_QUANTUM, rounding=ROUND_HALF_UP)
        return float(max(fee, POLYMARKET_FEE_QUANTUM))

    def per_contract(self, price: float, *, maker: bool = False, size: float = 1.0) -> float:
        """Average fee per contract for an order of ``size`` contracts."""
        return self.order_fee(price, size, maker=maker) / size if size > 0 else 0.0


FREE = QuadraticFeeModel(rate=0.0)


def polymarket_fee_model(market: Mapping[str, Any]) -> Optional[QuadraticFeeModel]:
    """Fee model from a Gamma market, or None when it cannot be priced.

    A market with fees enabled but no readable schedule is unpriceable rather
    than assumed free, matching how Kalshi ``flat`` fee markets are skipped.
    """
    if market.get("feesEnabled") is False:
        return FREE
    schedule = market.get("feeSchedule")
    if not isinstance(schedule, Mapping):
        return None
    try:
        rate = float(schedule["rate"])
        exponent = float(schedule.get("exponent", 1))
    except (KeyError, TypeError, ValueError):
        return None
    if not 0 <= rate < 1 or exponent <= 0:
        return None
    taker_only = schedule.get("takerOnly", True) is not False
    # A schedule that also charges makers states no maker rate; charge the
    # taker rate so estimates stay conservative.
    return QuadraticFeeModel(rate=rate, exponent=exponent, maker_share=0.0 if taker_only else 1.0)
