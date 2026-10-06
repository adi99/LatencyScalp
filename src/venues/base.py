"""Exchange-neutral contract between the strategy and a prediction-market venue.

Every venue quotes binary outcome contracts that pay $1. The strategy reasons
in probabilities (0..1) and whole-dollar fees, so adapters convert their
exchange's native units (Kalshi cents, Polymarket decimal strings) at the
boundary. Nothing in here talks to a network or knows about one exchange.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable, Dict, Mapping, Optional, Protocol, runtime_checkable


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


@dataclass(frozen=True)
class OrderRequest:
    """One order for an outcome contract.

    ``price`` is a probability limit. ``time_in_force`` is ``ioc`` (fill what
    is available now, cancel the rest; Polymarket calls this FAK) or ``gtc``.
    """

    market_id: str
    outcome: str
    action: str  # "buy" | "sell"
    price: float
    size: float
    client_order_id: str
    time_in_force: str = "ioc"
    post_only: bool = False


@runtime_checkable
class FeeModel(Protocol):
    """Fee for one order on a venue, in dollars."""

    def order_fee(self, price: float, size: float, *, maker: bool = False) -> float: ...


@runtime_checkable
class Venue(Protocol):
    """What the strategy needs from an exchange.

    Market data (``book_top``, ``is_book_ready``, ``subscribe_books``) and
    fees are required of every venue. Trading calls return the venue's raw
    response; callers that need exchange-specific fields still read them, so
    adapters stay thin until the executor is moved onto this interface.
    """

    name: str

    def book_top(self, market_id: str, outcome: str = "yes") -> BookTop: ...

    def is_book_ready(self, market_id: str) -> bool: ...

    def order_fee(
        self, market_id: str, price: float, size: float, *, maker: bool = False,
    ) -> float: ...

    async def subscribe_books(self, market_ids: list[str]) -> None: ...

    async def place_order(self, order: OrderRequest) -> Dict[str, Any]: ...

    async def cancel_order(self, order_id: str) -> Dict[str, Any]: ...

    async def get_positions(self) -> Dict[str, Any]: ...

    async def get_balance(self) -> Dict[str, Any]: ...

    def on_book_update(self, callback: Callable[[Mapping[str, Any]], Any]) -> None: ...

    def on_fill(self, callback: Callable[[Mapping[str, Any]], Any]) -> None: ...

    async def close(self) -> None: ...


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
