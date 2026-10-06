"""Kalshi behind the exchange-neutral ``Venue`` interface.

A thin adapter: books come from the existing ``KalshiOrderbookManager``,
fees from the existing ``FeeCalculator`` (per-market Kalshi schedules), and
orders from ``KalshiAsyncClient``. It converts cents to probabilities and adds
no behaviour of its own, so routing a caller through it never changes what
Kalshi sees.
"""

from __future__ import annotations

from typing import Any, Callable, Dict, Mapping

from .base import BookTop, OrderRequest


def _probability(cents: Any) -> float | None:
    return None if cents is None else float(cents) / 100.0


def _cents(probability: float) -> int:
    return int(round(probability * 100))


class KalshiVenue:
    """``Venue`` over the bot's existing Kalshi client, books and fees."""

    name = "kalshi"

    def __init__(self, client, orderbook_manager, fee_calculator):
        self.client = client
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

    def is_book_ready(self, market_id: str) -> bool:
        return bool(self.books.is_ready(market_id))

    def order_fee(self, market_id: str, price: float, size: float, *, maker: bool = False) -> float:
        return float(self.fees.order_fee(size, price * 100, is_maker=maker, ticker=market_id))

    async def subscribe_books(self, market_ids: list[str]) -> None:
        await self.client.subscribe_orderbook(market_ids)

    async def place_order(self, order: OrderRequest) -> Dict[str, Any]:
        if order.outcome.lower() != "yes":
            raise ValueError("Kalshi orders are YES-only; buy the other market's YES instead")
        return await self.client.create_order(
            ticker=order.market_id, side="yes", action=order.action, count=order.size,
            yes_price=_cents(order.price), client_order_id=order.client_order_id,
            time_in_force=("immediate_or_cancel" if order.time_in_force == "ioc" else "good_till_canceled"),
            post_only=order.post_only,
        )

    async def cancel_order(self, order_id: str) -> Dict[str, Any]:
        return await self.client.cancel_order(order_id)

    async def get_positions(self) -> Dict[str, Any]:
        return await self.client.get_positions()

    async def get_balance(self) -> Dict[str, Any]:
        return await self.client.get_balance()

    def on_book_update(self, callback: Callable[[Mapping[str, Any]], Any]) -> None:
        self.client.on_orderbook_update(callback)

    def on_fill(self, callback: Callable[[Mapping[str, Any]], Any]) -> None:
        self.client.on_fill(callback)

    async def close(self) -> None:
        await self.client.close()
