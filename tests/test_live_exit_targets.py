from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from src.strategy.exit_monitor import PositionExitMonitor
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


@pytest.mark.asyncio
async def test_pinnacle_reversal_exits_before_stop_loss_and_min_hold():
    # Entered at 52 expecting 60; Pinnacle now says 45. The bid has not yet
    # fallen far enough to trip the stop, and the minimum hold is not reached.
    monitor, _calls = _monitor(51, 52, entry_price=52, target_price=60, fair_prob=0.45, min_hold=10.0)

    result = await monitor._check_exit_conditions(_position(52))

    assert result.should_exit
    assert result.reason == "edge_gone"
    assert result.exit_price == 51
    assert monitor.position_targets["TEST:yes"]["target_price"] == pytest.approx(45)


@pytest.mark.asyncio
async def test_target_follows_live_fair_value_while_edge_remains():
    # Pinnacle moved further our way: hold for the new, higher target.
    monitor, calls = _monitor(53, 54, entry_price=52, target_price=58, fair_prob=0.70)

    result = await monitor._check_exit_conditions(_position(52))

    assert not result.should_exit
    assert result.reason == "holding"
    assert calls == [("TEST", "yes")]
    assert monitor.position_targets["TEST:yes"]["target_price"] == pytest.approx(70)


@pytest.mark.asyncio
async def test_convergence_exit_takes_precedence_over_edge_gone():
    # Kalshi caught up with Pinnacle: both rules agree, and it is a convergence.
    monitor, _calls = _monitor(59, 60, entry_price=52, target_price=58, fair_prob=0.60)

    result = await monitor._check_exit_conditions(_position(52))

    assert result.should_exit
    assert result.reason == "convergence"


@pytest.mark.asyncio
async def test_missing_live_fair_value_keeps_last_target():
    monitor, _calls = _monitor(51, 52, entry_price=52, target_price=60, fair_prob=None)

    result = await monitor._check_exit_conditions(_position(52))

    assert not result.should_exit
    assert monitor.position_targets["TEST:yes"]["target_price"] == 60


@pytest.mark.asyncio
async def test_provider_failure_keeps_last_target():
    monitor, _calls = _monitor(51, 52, entry_price=52, target_price=60)

    async def failing(ticker, side):
        raise RuntimeError("feed down")

    monitor.fair_value_provider = failing

    result = await monitor._check_exit_conditions(_position(52))

    assert not result.should_exit
    assert monitor.position_targets["TEST:yes"]["target_price"] == 60


@pytest.mark.asyncio
@pytest.mark.parametrize("break_even_hold,expected", [(2.0, "break_even"), (5.0, "holding")])
async def test_break_even_waits_for_its_configured_hold(break_even_hold, expected):
    # Held 3s with a profitable bid, far from the target.
    monitor, _calls = _monitor(58, 59, entry_price=52, target_price=70)
    monitor.config.BREAK_EVEN_MIN_HOLD_SECONDS = break_even_hold

    result = await monitor._check_exit_conditions(_position(52))

    assert result.reason == expected
