from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from src.strategy.exit_monitor import PositionExitMonitor
from tests.factories import make_exit_monitor


def _monitor():
    monitor = make_exit_monitor()
    monitor.position_targets = {}
    monitor.pending_exit_orders = {}
    return monitor


def test_reconciled_positions_are_registered_for_exit_monitoring():
    monitor = _monitor()
    entry_time = datetime.now(timezone.utc) - timedelta(seconds=30)

    summary = monitor.register_reconciled_state([
        {
            "ticker": "KXNBA-26MAY11GSWLAL-GSW",
            "side": "yes",
            "size": 2,
            "entry_price": 47,
            "entry_time": entry_time,
            "pinnacle_target_price": None,
            "client_order_id": None,
        }
    ])

    key = "KXNBA-26MAY11GSWLAL-GSW:yes"
    assert summary == {"positions": 1, "pending_exits": 0}
    assert monitor.position_targets[key] == {
        "ticker": "KXNBA-26MAY11GSWLAL-GSW",
        "side": "yes",
        "entry_price": 47,
        "target_price": 47,
        "entry_time": entry_time,
        "client_order_id": None,
        "reconciled_from_exchange": True,
    }


def test_reconciled_open_sell_order_restores_pending_exit_block():
    monitor = _monitor()

    summary = monitor.register_reconciled_state(
        positions=[
            {
                "ticker": "KXNBA-26MAY11GSWLAL-GSW",
                "side": "yes",
                "size": 2,
                "entry_price": 47,
            }
        ],
        pending_orders=[
            {
                "client_order_id": "exit-open-1",
                "ticker": "KXNBA-26MAY11GSWLAL-GSW",
                "side": "yes",
                "action": "sell",
                "size": 2,
                "price": 48,
            },
            {
                "client_order_id": "entry-open-1",
                "ticker": "KXNBA-26MAY11GSWLAL-LAL",
                "side": "yes",
                "action": "buy",
                "size": 1,
                "price": 52,
            },
        ],
    )

    assert summary == {"positions": 1, "pending_exits": 1}
    pending = monitor.pending_exit_orders["KXNBA-26MAY11GSWLAL-GSW:yes"]
    assert pending[0] == "exit-open-1"
    assert isinstance(pending[1], float)


class _StaleOrderbookManager:
    def __init__(self, bid):
        self.bid = bid

    def is_ready(self, ticker):
        return True

    def get_age_seconds(self, ticker):
        return 10.0

    def get_best_bid_ask(self, ticker, side):
        return self.bid, self.bid + 2

    def get_depth(self, ticker, side, price):
        return 100


def _exit_monitor_for_stale_bid(bid):
    monitor = make_exit_monitor()
    monitor.position_targets = {
        "TEST:yes": {
            "ticker": "TEST",
            "side": "yes",
            "entry_price": 50,
            "target_price": 50,
            "entry_time": datetime.now(timezone.utc) - timedelta(seconds=30),
            "client_order_id": "entry-1",
        }
    }
    monitor.orderbook_manager = _StaleOrderbookManager(bid)
    monitor.orderbook_guard = None
    monitor.market_index = None
    monitor.config = SimpleNamespace(
        ORDERBOOK_STALENESS_SECONDS=2.0,
        MAX_BID_ASK_SPREAD=0.05,
        MIN_ORDERBOOK_DEPTH=10,
        MARKET_STALENESS_BUFFER_SECONDS=300,
        MIN_HOLD_TIME_SECONDS=0.0,
        MAX_HOLD_TIME_SECONDS=10.0,
        CONVERGENCE_THRESHOLD_CENTS=2,
        MAX_LOSS_CENTS=5,
        MIN_NET_PROFIT_DOLLARS=0.0,
        KALSHI_FEE_FREE_MIN_PRICE=0,
        KALSHI_FEE_FREE_MAX_PRICE=100,
        KALSHI_MAKER_FEE_COEFFICIENT=0.0175,
        KALSHI_FEE_COEFFICIENT=0.07,
    )
    return monitor


@pytest.mark.asyncio
async def test_timeout_can_exit_using_stale_last_known_bid():
    monitor = _exit_monitor_for_stale_bid(49)
    position = {
        "ticker": "TEST",
        "side": "yes",
        "size": 10,
        "entry_price": 50,
        "entry_time": datetime.now(timezone.utc) - timedelta(seconds=30),
    }

    result = await monitor._check_exit_conditions(position)

    assert result.should_exit
    assert result.reason == "timeout"
    assert result.exit_price == 49


@pytest.mark.asyncio
async def test_stop_loss_can_exit_using_stale_last_known_bid():
    monitor = _exit_monitor_for_stale_bid(44)
    position = {
        "ticker": "TEST",
        "side": "yes",
        "size": 10,
        "entry_price": 50,
        "entry_time": datetime.now(timezone.utc) - timedelta(seconds=3),
    }

    result = await monitor._check_exit_conditions(position)

    assert result.should_exit
    assert result.reason == "stop_loss"
    assert result.exit_price == 44
