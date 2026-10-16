"""Polymarket market data, lag observation, and trading.

Named ``polymarket_venue`` to keep it apart from ``src/pinnacle`` (the signal
feed). See docs/POLYMARKET.md.
"""

from pathlib import Path

from .catalog import PolymarketCatalog, PolymarketGame, PolymarketOutcome, parse_games
from .market_stream import PolymarketBooks, PolymarketMarketStream
from .matcher import PolymarketMatch, PolymarketMatcher
from .observer import KalshiQuote, PolymarketLagObserver
from .venue import PolymarketVenue, build_market_data, build_polymarket_venue


def build_lag_observer(
    config, kalshi_quote: KalshiQuote | None = None, market_data=None, sportsmeld_client=None,
) -> PolymarketLagObserver:
    """Wire the observer from ``Config``, sharing ``market_data`` when trading also runs."""
    catalog, stream, matcher = market_data or build_market_data(config, sportsmeld_client)
    observer = PolymarketLagObserver(
        catalog, stream, matcher,
        output_path=Path(config.POLYMARKET_OBSERVER_FILE),
        min_edge=config.MIN_EDGE_THRESHOLD,
        max_spread=config.MAX_BID_ASK_SPREAD,
        convergence=config.CONVERGENCE_THRESHOLD_CENTS / 100,
        window_seconds=config.POLYMARKET_OBSERVER_WINDOW_SECONDS,
        reference_size=config.POLYMARKET_OBSERVER_REFERENCE_SIZE,
        kalshi_quote=kalshi_quote,
    )
    from .delay import DelayBudget
    observer.delay_budget = DelayBudget(
        request_floor=getattr(config, 'POLYMARKET_REQUEST_TAIL_FLOOR_SECONDS', 1.0),
        queue_floor=getattr(config, 'POLYMARKET_QUEUE_TAIL_FLOOR_SECONDS', .1))
    return observer


__all__ = [
    "PolymarketBooks", "PolymarketCatalog", "PolymarketGame", "PolymarketLagObserver",
    "PolymarketMarketStream", "PolymarketMatch", "PolymarketMatcher", "PolymarketOutcome",
    "PolymarketVenue", "build_lag_observer", "build_market_data", "build_polymarket_venue", "parse_games",
]
