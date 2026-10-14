"""Exchange-neutral book snapshots and scalp-edge calculation.

Every venue quotes binary outcome contracts that pay $1. The strategy reasons
in probabilities (0..1) and whole-dollar fees, so adapters convert their
exchange's native units (Kalshi cents, Polymarket decimal strings) at the
boundary. Nothing in here talks to a network or knows about one exchange.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable, Dict, Optional


@dataclass(frozen=True)
class BookTop:
    """Best bid and ask for buying one outcome, in probability units.

    ``bid``/``ask`` are None when that side is empty. ``ready`` is False until
    the venue has a complete, trustworthy book (snapshot applied, stream up).
    ``age_seconds`` is the time since the last applied update, when known.
    """

    bid: Optional[float]
    ask: Optional[float]
    bid_size: float = 0.0
    ask_size: float = 0.0
    ready: bool = False
    age_seconds: Optional[float] = None

    @property
    def spread(self) -> Optional[float]:
        if self.bid is None or self.ask is None:
            return None
        return self.ask - self.bid

    def as_dict(self) -> Dict[str, Any]:
        return {
            "bid": self.bid, "ask": self.ask, "bid_size": self.bid_size,
            "ask_size": self.ask_size, "ready": self.ready, "age_seconds": self.age_seconds,
        }


def net_scalp_edge(
    fair: float,
    top: BookTop,
    *,
    fee: Callable[[float], float],
) -> Optional[float]:
    """Per-contract edge of buying at the ask and selling back after repricing.

    Mirrors the strategy's entry rule (see docs/STRATEGY.md): the realizable
    edge is ``fair - ask - spread``, the exit is modelled at ``fair - spread``,
    and ``fee(price)`` returns the per-contract taker fee at a price. None when
    the book cannot be priced.
    """
    if top.bid is None or top.ask is None or not 0 < top.bid < top.ask < 1:
        return None
    spread = top.ask - top.bid
    exit_price = min(0.99, max(0.01, fair - spread))
    return fair - top.ask - spread - fee(top.ask) - fee(exit_price)
