"""Shared builders for test_exit_rules.py (exit rules: targets, stops, profit exits and fees); other test modules use them too."""
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from tests.factories import make_exit_monitor


class _FreshOrderbookManager:
    def __init__(self, bid, ask):
        self.bid = bid
        self.ask = ask

    def is_ready(self, ticker):
        return True

    def get_age_seconds(self, ticker):
        return 0.1

    def get_best_bid_ask(self, ticker, side):
        return self.bid, self.ask

    def get_depth(self, ticker, side, price):
        return 100


def _monitor(bid, ask, *, entry_price, target_price, fair_prob=None, min_hold=0.0):
    monitor = make_exit_monitor()
    monitor.position_targets = {
        "TEST:yes": {
            "ticker": "TEST",
            "side": "yes",
            "entry_price": entry_price,
            "entry_bid": entry_price - 1,
            "target_price": target_price,
            "entry_time": datetime.now(timezone.utc) - timedelta(seconds=3),
            "client_order_id": "entry-1",
        }
    }
    monitor.orderbook_manager = _FreshOrderbookManager(bid, ask)
    monitor.orderbook_guard = None
    monitor.market_index = None
    monitor.config = SimpleNamespace(
        ORDERBOOK_STALENESS_SECONDS=2.0,
        MAX_BID_ASK_SPREAD=0.05,
        MIN_ORDERBOOK_DEPTH=10,
        MARKET_STALENESS_BUFFER_SECONDS=300,
        MIN_HOLD_TIME_SECONDS=min_hold,
        MAX_HOLD_TIME_SECONDS=60.0,
        CONVERGENCE_THRESHOLD_CENTS=2,
        MAX_LOSS_CENTS=5,
        MIN_NET_PROFIT_DOLLARS=0.0,
        EDGE_GONE_EXIT_CENTS=0.0,
        KALSHI_FEE_FREE_MIN_PRICE=0,
        KALSHI_FEE_FREE_MAX_PRICE=100,
        KALSHI_MAKER_FEE_COEFFICIENT=0.0175,
        KALSHI_FEE_COEFFICIENT=0.07,
    )
    calls = []

    async def provider(ticker, side):
        calls.append((ticker, side))
        return fair_prob

    monitor.fair_value_provider = provider
    return monitor, calls


def _position(entry_price):
    return {
        "ticker": "TEST",
        "side": "yes",
        "size": 10,
        "entry_price": entry_price,
        "entry_time": datetime.now(timezone.utc) - timedelta(seconds=3),
    }
