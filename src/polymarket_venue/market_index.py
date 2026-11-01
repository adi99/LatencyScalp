"""Market metadata for Polymarket outcomes the bot may trade.

Answers the same questions as the Kalshi ``KalshiMarketIndex`` for ``PM-``
tickers: metadata for an entry, the fee structure, and whether the market is
about to close. Outcomes are registered when an alert matches a game.

Gamma's ``endDate`` is not a reliable close time for sports markets (it is
often the scheduled date, sometimes before the game), so the close time is the
game start plus ``max_game_hours``. Entries stop after that.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional

from src.utils.fee_schedule import MarketFee
from src.venues.tickers import asset_id_for, polymarket_ticker

from .catalog import PolymarketGame, PolymarketOutcome

# FeeCalculator prices quadratic fees as KALSHI_FEE_COEFFICIENT x multiplier.
KALSHI_BASE_FEE_RATE = 0.07


def market_fee_for(outcome: PolymarketOutcome, base_rate: float = KALSHI_BASE_FEE_RATE) -> Optional[MarketFee]:
    """Express a Polymarket fee schedule in the bot's existing fee model.

    Polymarket charges takers ``rate x p x (1-p)`` and never charges makers,
    which is Kalshi's ``quadratic`` type with multiplier ``rate / 0.07``. The
    shared FeeCalculator rounds each order up to its fee precision (default a
    cent), slightly over-estimating Polymarket's 5-decimal fee: conservative.
    Exact fees are recorded per fill. Exponents other than 1 are unpriceable.
    """
    if outcome.fee is None or outcome.fee.exponent != 1:
        return MarketFee(fee_type="unpriceable", multiplier=0.0)
    return MarketFee(fee_type="quadratic", multiplier=outcome.fee.rate / base_rate)


class PolymarketMarketIndex:
    def __init__(self, *, max_game_hours: float = 5.0, min_daily_volume_usd: float = 0.0,
                 kalshi_min_daily_volume: float = 0.0, clock=None):
        self.max_game_hours = max_game_hours
        self.min_daily_volume_usd = min_daily_volume_usd
        self.kalshi_min_daily_volume = kalshi_min_daily_volume
        self.clock = clock or (lambda: datetime.now(timezone.utc))
        self.market_metadata: Dict[str, Dict[str, Any]] = {}
        self.outcomes: Dict[str, PolymarketOutcome] = {}

    def register(self, game: PolymarketGame, outcome: PolymarketOutcome, *, event_ticker: str) -> str:
        """Index one outcome; returns its ``PM-`` ticker. Re-registering refreshes it."""
        ticker = polymarket_ticker(outcome.asset_id)
        close = game.start + timedelta(hours=self.max_game_hours)
        # The shared liquidity filter compares a 24h volume in contracts; the
        # Polymarket threshold is in dollars, so map pass/fail onto it.
        liquid = outcome.volume_24h_usd >= self.min_daily_volume_usd
        self.outcomes[ticker] = outcome
        self.market_metadata[ticker] = {
            "venue": "polymarket",
            "ticker": ticker,
            "asset_id": outcome.asset_id,
            "condition_id": outcome.condition_id,
            "outcome_index": outcome.outcome_index,
            "title": game.title,
            "outcome_name": outcome.name,
            "event_ticker": event_ticker,
            "series_ticker": game.series or "polymarket",
            "start_time_utc": game.start,
            "close_time_utc": close,
            "seconds_delay": outcome.seconds_delay,
            "tick_size": outcome.tick_size,
            "min_order_size": outcome.min_size,
            'settlement_rules': outcome.settlement_rules,
            "neg_risk": game.neg_risk,
            "volume_24h_usd": outcome.volume_24h_usd,
            "volume_24h": self.kalshi_min_daily_volume if liquid else 0,
            "fee": market_fee_for(outcome),
        }
        return ticker

    def register_held(self, ticker: str, *, event_ticker: str, label: Optional[str] = None) -> str:
        """Index a held outcome missing from the catalog so it can be exited.

        With no known close time it reports closing soon, so it never takes an
        entry; exits sell at the bid. A later catalog match replaces it.
        """
        self.market_metadata[ticker] = {
            "venue": "polymarket",
            "ticker": ticker,
            "asset_id": asset_id_for(ticker),
            "title": label or ticker,
            "event_ticker": event_ticker,
            "series_ticker": "polymarket",
            "close_time_utc": None,
            "seconds_delay": None,
            "volume_24h": 0,
            "fee": MarketFee(fee_type="unpriceable", multiplier=0.0),
            "held_only": True,
        }
        return ticker

    def held_only_tickers(self) -> list:
        return [ticker for ticker, metadata in self.market_metadata.items() if metadata.get("held_only")]

    def get_market_metadata(self, ticker: str) -> Optional[Dict[str, Any]]:
        metadata = self.market_metadata.get(ticker)
        return dict(metadata) if metadata is not None else None

    def get_market_fee(self, ticker: str) -> Optional[MarketFee]:
        metadata = self.market_metadata.get(ticker)
        return metadata.get("fee") if metadata else None

    def _seconds_until_close(self, ticker: str) -> float:
        metadata = self.market_metadata.get(ticker)
        if metadata is None or metadata.get("close_time_utc") is None:
            # Unknown close time: treat as closing now so no entry can pass.
            return 0.0
        return (metadata["close_time_utc"] - self.clock()).total_seconds()

    def is_market_closing_soon(self, ticker: str, buffer_seconds: int = 60) -> bool:
        return self._seconds_until_close(ticker) <= buffer_seconds

    async def check_market_closing_soon(self, ticker: str, buffer_seconds: int = 60) -> bool:
        return self.is_market_closing_soon(ticker, buffer_seconds)
