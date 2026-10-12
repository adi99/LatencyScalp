"""Polymarket books through the Kalshi orderbook-manager interface, in cents.

The strategy, entry guard, exit monitor and liquidity filter read books via
``KalshiOrderbookManager``'s methods: per side (``yes``/``no``) bids only, with
the ask implied by the opposite side (YES ask = 100 - NO bid). A ``PM-`` ticker
is one outcome token, so its YES side is that token's book and its NO side is
the complement: a NO bid at ``100 - a`` for every YES ask at ``a``. Prices are
cents on the market's tick grid, kept exact (a 0.1-cent tick gives 48.5).
"""

from __future__ import annotations

from typing import Any, Dict, Optional, Tuple

from src.venues.tickers import asset_id_for, is_polymarket_ticker

from .market_stream import PolymarketBooks


def to_cents(price: Optional[float]) -> Optional[float | int]:
    if price is None:
        return None
    value = round(price * 100, 4)
    return int(value) if value == int(value) else value


class PolymarketOrderbookView:
    def __init__(self, books: PolymarketBooks):
        self.books = books

    def _levels(self, ticker: str, side: str) -> Dict[float | int, float]:
        """Bid levels for ``side`` in cents -> size."""
        if not is_polymarket_ticker(ticker):
            return {}
        asset = asset_id_for(ticker)
        if side == "yes":
            return {to_cents(price): size for price, size in (self.books.bids.get(asset) or {}).items()}
        if side == "no":
            return {to_cents(round(1 - price, 6)): size for price, size in (self.books.asks.get(asset) or {}).items()}
        return {}

    def book_version(self, ticker: str) -> int:
        """Applied updates to this outcome's book; grows with every change."""
        if not is_polymarket_ticker(ticker):
            return 0
        return self.books.versions.get(asset_id_for(ticker), 0)

    def exchange_ts_ms(self, ticker: str) -> Any:
        """Polymarket's timestamp of the latest book update, in epoch milliseconds."""
        if not is_polymarket_ticker(ticker):
            return None
        return self.books.exchange_ts_ms.get(asset_id_for(ticker))

    def is_ready(self, ticker: str) -> bool:
        return is_polymarket_ticker(ticker) and asset_id_for(ticker) in self.books.ready

    def get_best_bid(self, ticker: str, side: str = "yes"):
        # Only the top level is converted: these reads sit on the entry path.
        # The result equals the best of the fully converted ``_levels``.
        if not is_polymarket_ticker(ticker):
            return None
        asset = asset_id_for(ticker)
        if side == "yes":
            bids = self.books.bids.get(asset)
            return to_cents(max(bids)) if bids else None
        if side == "no":
            asks = self.books.asks.get(asset)
            return to_cents(round(1 - min(asks), 6)) if asks else None
        return None

    def get_best_ask(self, ticker: str, side: str = "yes"):
        opposite = self.get_best_bid(ticker, "no" if side == "yes" else "yes")
        return round(100 - opposite, 4) if opposite is not None else None

    def get_best_bid_ask(self, ticker: str, side: str = "yes") -> Tuple[Any, Any]:
        bid, ask = self.get_best_bid(ticker, side), self.get_best_ask(ticker, side)
        return bid, (int(ask) if ask is not None and ask == int(ask) else ask)

    def get_spread(self, ticker: str, side: str = "yes"):
        bid, ask = self.get_best_bid_ask(ticker, side)
        return None if bid is None or ask is None else round(ask - bid, 4)

    def get_depth(self, ticker: str, side: str = "yes", price=None) -> float:
        levels = self._levels(ticker, side)
        if price is None:
            return sum(levels.values())
        return levels.get(to_cents(float(price) / 100), 0)

    def get_age_seconds(self, ticker: str) -> Optional[float]:
        if not is_polymarket_ticker(ticker):
            return None
        return self.books.confirmed_age(asset_id_for(ticker))

    def get_quiet_seconds(self, ticker: str) -> Optional[float]:
        if not is_polymarket_ticker(ticker):
            return None
        updated = self.books.updated_at.get(asset_id_for(ticker))
        return None if updated is None else max(0.0, self.books.clock() - updated)

    def is_stale(self, ticker: str, max_age_seconds: float = 5.0) -> bool:
        age = self.get_age_seconds(ticker)
        return not self.is_ready(ticker) or age is None or age > max_age_seconds

    def get_orderbook_snapshot(self, ticker: str) -> Optional[Dict[str, Any]]:
        if not self.is_ready(ticker):
            return None
        snapshot: Dict[str, list] = {"yes": [], "no": []}
        for side, other in (("yes", "no"), ("no", "yes")):
            snapshot[side].extend({"price": p, "type": "bid", "size": s} for p, s in self._levels(ticker, side).items())
            snapshot[side].extend(
                {"price": round(100 - p, 4), "type": "ask", "size": s}
                for p, s in self._levels(ticker, other).items()
            )
        return snapshot
