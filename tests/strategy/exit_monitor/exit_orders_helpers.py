"""Shared builders for test_exit_orders.py (exit orders: emergency, maker, minimum size, isolation); other test modules use them too."""
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

from src.strategy.exit_monitor import PositionExitMonitor
from src.utils.orderbook_guard import OrderbookGuard
from tests.strategy.exit_monitor.exit_rules_helpers import _monitor


class Book:
    def __init__(self, side, bid=44, ask=46, depth=2):
        self.side = side
        self.bid, self.ask, self.depth = bid, ask, depth
        self.ready, self.age = True, 0.5
        self.depth_calls = []

    def is_ready(self, ticker):
        return self.ready

    def get_age_seconds(self, ticker):
        return self.age

    def get_best_bid_ask(self, ticker, side):
        assert side == self.side
        return self.bid, self.ask

    def get_depth(self, ticker, side, price):
        self.depth_calls.append((ticker, side, price))
        # Opposite-contract depth and total-book depth must never size a sell.
        assert (ticker, side, price) == ("TEST", self.side, self.bid)
        if isinstance(self.depth, Exception):
            raise self.depth
        return self.depth


class Index:
    closing = False

    def is_market_closing_soon(self, ticker, buffer_seconds):
        return self.closing

    def get_market_metadata(self, ticker):
        return {}


def setup(side="yes", reason="stop_loss", size=8, depth=2):
    # The entry at 50 is registered against the entry-time book (bid 48);
    # the market then moves to the scenario's bid.
    book = Book(side, bid=48, ask=50, depth=depth)
    index = Index()
    config = SimpleNamespace(
        EXIT_MONITOR_INTERVAL=0,
        ORDERBOOK_STALENESS_SECONDS=2,
        MAX_BID_ASK_SPREAD=0.05,
        MIN_ORDERBOOK_DEPTH=10,
        MARKET_STALENESS_BUFFER_SECONDS=300,
        MIN_HOLD_TIME_SECONDS=10,
        MAX_HOLD_TIME_SECONDS=60,
        MAX_LOSS_CENTS=5,
        CONVERGENCE_THRESHOLD_CENTS=2,
        MIN_NET_PROFIT_DOLLARS=0.01,
        KALSHI_FEE_FREE_MIN_PRICE=0,
        KALSHI_FEE_FREE_MAX_PRICE=100,
        KALSHI_MAKER_FEE_COEFFICIENT=0.0175,
        KALSHI_FEE_COEFFICIENT=0.07,
    )
    position = {
        "ticker": "TEST", "side": side, "size": size, "entry_price": 50,
        "entry_time": datetime.now(timezone.utc) - timedelta(seconds=1 if reason == "stop_loss" else 120),
    }
    executor = SimpleNamespace(execute_trade=AsyncMock(return_value="exit-1"))
    manager = SimpleNamespace(get_all_positions=AsyncMock(return_value=[position]))
    guard = OrderbookGuard(
        max_age_seconds=2, max_spread_dollars=0.05, min_depth=10,
        market_close_buffer_seconds=300, market_index=index,
    )
    monitor = PositionExitMonitor(manager, book, executor, config, guard, index)
    monitor.register_position("TEST", side, 50, 65, "entry-1")
    book.bid = 43 if reason == "stop_loss" else 49
    book.ask = book.bid + 2
    return monitor, position, book, index


def _maker_monitor(bid, ask, *, enabled=True, fair_prob=0.60):
    # Entered at 52 with a 60 target; the market has repriced to it.
    monitor, _calls = _monitor(bid, ask, entry_price=52, target_price=60, fair_prob=fair_prob)
    monitor.config.MAKER_EXITS_ENABLED = enabled
    monitor.config.MAKER_EXIT_TIMEOUT_SECONDS = 5
    monitor.pending_exit_orders = {}
    monitor.maker_exit_orders = {}
    return monitor


PM = "PM-t-mav"


class Index_polymarket_min_order_size:
    def __init__(self, minimum=5):
        self.metadata = {PM: {"min_order_size": minimum}}

    def get_market_metadata(self, ticker):
        return self.metadata.get(ticker)


def _monitor_polymarket_min_order_size(minimum=5):
    executor = SimpleNamespace(execute_trade=AsyncMock(return_value="exit-1"))
    monitor = PositionExitMonitor(
        position_manager=SimpleNamespace(), orderbook_manager=SimpleNamespace(), executor=executor,
        config=SimpleNamespace(), market_index=Index_polymarket_min_order_size(minimum),
    )
    return monitor, executor
