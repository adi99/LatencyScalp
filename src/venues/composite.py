"""Route per-ticker market data to the venue that owns the ticker.

Kalshi components stay authoritative for every Kalshi ticker and attribute;
only ``PM-`` tickers are answered by the Polymarket side. With Polymarket
disabled the bot never builds these, so Kalshi behaviour is untouched.
"""

from __future__ import annotations

from typing import Any

from .tickers import is_polymarket_ticker

_BOOK_METHODS = frozenset({
    "is_ready", "get_best_bid", "get_best_ask", "get_best_bid_ask", "get_spread",
    "get_depth", "get_age_seconds", "get_quiet_seconds", "is_stale", "get_orderbook_snapshot",
    "book_version",
})
_INDEX_METHODS = frozenset({
    "get_market_metadata", "get_market_fee", "is_market_closing_soon", "check_market_closing_soon",
})


class _TickerRouter:
    _routed: frozenset = frozenset()

    def __init__(self, kalshi: Any, polymarket: Any):
        object.__setattr__(self, "kalshi", kalshi)
        object.__setattr__(self, "polymarket", polymarket)

    def __getattr__(self, name: str) -> Any:
        target = getattr(self.kalshi, name)
        if name not in self._routed:
            return target
        polymarket_method = getattr(self.polymarket, name)

        def routed(*args, **kwargs):
            ticker = args[0] if args else kwargs.get("ticker")
            method = polymarket_method if is_polymarket_ticker(ticker) else target
            return method(*args, **kwargs)

        return routed

    def __setattr__(self, name: str, value: Any) -> None:
        setattr(self.kalshi, name, value)


class VenueOrderbookManager(_TickerRouter):
    """``KalshiOrderbookManager`` for Kalshi tickers, Polymarket books for ``PM-``."""

    _routed = _BOOK_METHODS


class VenueMarketIndex(_TickerRouter):
    """``KalshiMarketIndex`` for Kalshi tickers, Polymarket metadata for ``PM-``."""

    _routed = _INDEX_METHODS

    @property
    def market_metadata(self):
        return self.kalshi.market_metadata
