"""Strict orderbook freshness and structure checks for live trading."""

from dataclasses import dataclass
from typing import Any, Optional

from src.matching.market_index import StaleCloseTimeError
from src.utils.fixed_point import spread_in_cents


def executable_buy_depth(orderbook_manager, ticker, side, limit_price, best_ask):
    """Count contracts offered at or below a buy limit on the current book."""
    opposite = "no" if side == "yes" else "yes"
    minimum_bid = round(100 - limit_price, 2)
    if not isinstance(best_ask, (int, float)) or best_ask == limit_price:
        return orderbook_manager.get_depth(ticker, opposite, minimum_bid)
    if best_ask > limit_price:
        return 0
    book = orderbook_manager.get_orderbook_snapshot(ticker) or {}
    return sum(level["size"] for level in book.get(opposite, ())
               if level["type"] == "bid" and level["price"] >= minimum_bid)


@dataclass
class OrderbookValidation:
    """Result of validating whether an orderbook can be traded."""

    ok: bool
    reason: str
    age_seconds: Optional[float] = None
    spread_cents: Optional[float] = None
    depth: int = 0
    best_bid: Optional[int] = None
    best_ask: Optional[int] = None
    # The book is ready but older than allowed (a known age, not a missing one).
    stale: bool = False
    snapshot_pending: bool = False


class OrderbookGuard:
    """Enforce fresh, sane, sufficiently deep orderbook data."""

    def __init__(
        self,
        *,
        max_age_seconds: float,
        max_spread_dollars: float,
        min_depth: int,
        market_close_buffer_seconds: float,
        market_index: Optional[Any] = None,
    ):
        if not 0 <= max_spread_dollars < float("inf"):
            raise ValueError("Orderbook spread limit must be finite and nonnegative")
        self.max_age_seconds = max_age_seconds
        self.max_spread_dollars = max_spread_dollars
        self.min_depth = min_depth
        self.market_close_buffer_seconds = market_close_buffer_seconds
        self.market_index = market_index

    @staticmethod
    def _depth_price(side: str, action: str, price: int) -> tuple[str, int]:
        if action == "buy":
            return ("no" if side == "yes" else "yes"), round(100 - price, 2)
        return side, price

    def _market_closing_soon(self, ticker: str) -> bool:
        if not self.market_index:
            return False
        try:
            return self.market_index.is_market_closing_soon(
                ticker,
                buffer_seconds=self.market_close_buffer_seconds,
            )
        except StaleCloseTimeError:
            return True

    def validate(
        self,
        *,
        orderbook_manager: Any,
        ticker: str,
        side: str,
        action: str,
        price: Optional[int] = None,
        size: int = 1,
        require_depth: bool = True,
    ) -> OrderbookValidation:
        """Validate an entry or exit against the current local orderbook."""
        if side not in ("yes", "no") or action not in ("buy", "sell"):
            return OrderbookValidation(False, f"Invalid side/action: {side}/{action}")

        if not orderbook_manager.is_ready(ticker):
            return OrderbookValidation(
                False, "Orderbook snapshot not received or resync pending", snapshot_pending=True,
            )

        current_snapshot = getattr(orderbook_manager, "has_current_snapshot", None)
        if action == "buy" and current_snapshot is not None and not current_snapshot(ticker):
            return OrderbookValidation(
                False, "Orderbook snapshot pending on the current connection", snapshot_pending=True,
            )

        age = orderbook_manager.get_age_seconds(ticker)
        if age is None or age > self.max_age_seconds:
            age_text = "unknown" if age is None else f"{age:.3f}s"
            return OrderbookValidation(
                False,
                f"Orderbook stale: age={age_text} > {self.max_age_seconds:.3f}s",
                age_seconds=age,
                stale=age is not None,
            )

        if self._market_closing_soon(ticker):
            return OrderbookValidation(
                False,
                f"Market closes within {self.market_close_buffer_seconds:.0f}s safety buffer",
                age_seconds=age,
            )

        best_bid, best_ask = orderbook_manager.get_best_bid_ask(ticker, side)
        if best_bid is None or best_ask is None:
            return OrderbookValidation(False, "Incomplete orderbook: missing bid or ask", age_seconds=age)

        if not 0 < best_bid < 100 or not 0 < best_ask < 100:
            return OrderbookValidation(
                False,
                f"Weird orderbook price: bid={best_bid}, ask={best_ask}",
                age_seconds=age,
                best_bid=best_bid,
                best_ask=best_ask,
            )

        spread = spread_in_cents(best_bid, best_ask)
        if spread <= 0:
            return OrderbookValidation(
                False,
                f"Crossed/weird orderbook: bid={best_bid}, ask={best_ask}",
                age_seconds=age,
                spread_cents=spread,
                best_bid=best_bid,
                best_ask=best_ask,
            )

        if spread / 100 > self.max_spread_dollars:
            return OrderbookValidation(
                False,
                f"Spread too wide: {spread:g}c > {self.max_spread_dollars * 100:g}c",
                age_seconds=age,
                spread_cents=spread,
                best_bid=best_bid,
                best_ask=best_ask,
            )

        intended_price = price if price is not None else (best_ask if action == "buy" else best_bid)
        if intended_price is None:
            return OrderbookValidation(False, "No intended order price", age_seconds=age)

        if action == "buy" and intended_price < best_ask:
            return OrderbookValidation(
                False,
                f"Buy price {intended_price}c is below current ask {best_ask}c",
                age_seconds=age,
                spread_cents=spread,
                best_bid=best_bid,
                best_ask=best_ask,
            )
        if action == "sell" and intended_price > best_bid:
            return OrderbookValidation(
                False,
                f"Sell price {intended_price}c is above current bid {best_bid}c",
                age_seconds=age,
                spread_cents=spread,
                best_bid=best_bid,
                best_ask=best_ask,
            )

        depth = 0
        if require_depth:
            depth_side, depth_price = self._depth_price(side, action, intended_price)
            depth = (executable_buy_depth(orderbook_manager, ticker, side, intended_price, best_ask)
                     if action == "buy" else orderbook_manager.get_depth(ticker, depth_side, depth_price))
            required_depth = max(size, self.min_depth)
            if depth < required_depth:
                return OrderbookValidation(
                    False,
                    f"Insufficient depth at the limit: {depth} < {required_depth} "
                    f"on {depth_side} {depth_price}c",
                    age_seconds=age,
                    spread_cents=spread,
                    depth=depth,
                    best_bid=best_bid,
                    best_ask=best_ask,
                )

        return OrderbookValidation(
            True,
            "fresh orderbook",
            age_seconds=age,
            spread_cents=spread,
            depth=depth,
            best_bid=best_bid,
            best_ask=best_ask,
        )
