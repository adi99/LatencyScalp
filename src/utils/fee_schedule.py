"""Per-market Kalshi fee structure.

Kalshi prices each series with a ``fee_type`` and ``fee_multiplier``, and an
event can override both (``fee_type_override`` / ``fee_multiplier_override``).
Per Kalshi's fee schedule and API field descriptions:

- The taker fee is ``round up(M × 0.07 × C × P × (1 − P))`` for every
  quadratic type, where M is the fee multiplier.
- ``quadratic`` charges no maker fee; resting orders that fill are free.
- ``quadratic_with_maker_fees`` charges makers 0.25 of the taker rate
  (``M × 0.0175``).
- ``quadratic_with_combo_maker_fees`` charges makers 0.5 of the taker rate.
- ``flat`` uses the schedule's Specific Trading Fees Table, which the API does
  not expose, so such markets cannot be priced and are not entered.
"""

from dataclasses import dataclass
from typing import Any, Callable, Mapping, Optional

# Maker fee as a share of the taker fee, by fee type.
MAKER_FEE_SHARE = {
    "quadratic": 0.0,
    "quadratic_with_maker_fees": 0.25,
    "quadratic_with_combo_maker_fees": 0.5,
}


@dataclass(frozen=True)
class MarketFee:
    """Fee structure that applies to one market."""

    fee_type: str
    multiplier: float

    @property
    def priceable(self) -> bool:
        """True when the bot can compute this market's fees."""
        return self.fee_type in MAKER_FEE_SHARE

    @classmethod
    def resolve(
        cls,
        series: Optional[Mapping[str, Any]],
        event: Optional[Mapping[str, Any]] = None,
    ) -> Optional["MarketFee"]:
        """Combine a series' fee with an event override, if one is set."""
        fee_type = (series or {}).get("fee_type")
        multiplier = (series or {}).get("fee_multiplier")
        # Each override applies on its own: an event may change only the
        # multiplier and keep the series' fee type, or only the type.
        if event and event.get("fee_type_override"):
            fee_type = event["fee_type_override"]
        if event and event.get("fee_multiplier_override") is not None:
            multiplier = event["fee_multiplier_override"]
        fee_type = getattr(fee_type, "value", fee_type)  # SDK enums
        if not isinstance(fee_type, str) or not fee_type:
            return None
        if isinstance(multiplier, bool) or not isinstance(multiplier, (int, float)) or multiplier < 0:
            return None
        return cls(fee_type=fee_type, multiplier=float(multiplier))


FeeLookup = Callable[[str], Optional[MarketFee]]


def fee_coefficient(
    market_fee: Optional[MarketFee],
    *,
    is_maker: bool,
    base_taker_coefficient: float,
    default_maker_coefficient: float,
) -> float:
    """Coefficient for one order in a market.

    Markets whose fee structure is unknown or unpriceable use the configured
    global coefficients.
    """
    if market_fee is None or not market_fee.priceable:
        return default_maker_coefficient if is_maker else base_taker_coefficient
    taker = base_taker_coefficient * market_fee.multiplier
    if is_maker:
        return taker * MAKER_FEE_SHARE[market_fee.fee_type]
    return taker


def lookup_market_fee(lookup: Optional[FeeLookup], ticker: Optional[str]) -> Optional[MarketFee]:
    """Return a market's fee structure, or None when it is not known."""
    if lookup is None or not ticker:
        return None
    try:
        return lookup(ticker)
    except Exception:
        return None
