"""Kalshi book snapshots and fees in exchange-neutral probability units."""

from __future__ import annotations

from typing import Any

from .base import BookTop


def _probability(cents: Any) -> float | None:
    return None if cents is None else float(cents) / 100.0


class KalshiVenue:
    """Read-only adapter over the WebSocket book manager and fee calculator."""

    name = "kalshi"

    def __init__(self, orderbook_manager, fee_calculator):
        self.books = orderbook_manager
        self.fees = fee_calculator

    def book_top(self, market_id: str, outcome: str = "yes") -> BookTop:
        side = outcome.lower()
        bid, ask = self.books.get_best_bid_ask(market_id, side)
        # Kalshi lists only bids: the YES ask at A is the NO bid at 100 - A.
        opposite = "no" if side == "yes" else "yes"
        ask_size = self.books.get_depth(market_id, opposite, round(100 - ask, 2)) if ask is not None else 0
        bid_size = self.books.get_depth(market_id, side, bid) if bid is not None else 0
        return BookTop(
            bid=_probability(bid), ask=_probability(ask),
            bid_size=float(bid_size or 0), ask_size=float(ask_size or 0),
            ready=bool(self.books.is_ready(market_id)),
            age_seconds=self.books.get_age_seconds(market_id),
        )

    def order_fee(self, market_id: str, price: float, size: float, *, maker: bool = False) -> float:
        return float(self.fees.order_fee(size, price * 100, is_maker=maker, ticker=market_id))
