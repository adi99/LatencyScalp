"""Past the hold time a position is kept while Pinnacle's live price still
shows an edge over the Kalshi bid, and sold at the hard limit regardless."""
from datetime import datetime, timedelta, timezone

import pytest

from src.strategy.exit_monitor import PositionExitMonitor
from tests.strategy.exit_monitor.exit_orders_helpers import setup


def _held(monitor, position, seconds):
    position["entry_time"] = datetime.now(timezone.utc) - timedelta(seconds=seconds)
    return position


def _fair(probability):
    async def provider(ticker, side):
        return probability
    return provider


@pytest.mark.asyncio
async def test_a_position_with_its_edge_still_open_is_held_past_the_hold_time():
    monitor, position, book, _ = setup(reason="timeout", size=8, depth=100)
    monitor.fair_value_provider = _fair(0.65)  # 65 - 2 spread - 49 bid = 14c upside
    result = await monitor._check_exit_conditions(_held(monitor, position, 120))
    assert result.reason != "timeout" and not result.should_exit
    assert not position.get("urgent_exit")


@pytest.mark.asyncio
async def test_the_hard_limit_sells_even_with_the_edge_open():
    monitor, position, book, _ = setup(reason="timeout", size=8, depth=100)
    monitor.fair_value_provider = _fair(0.65)
    limit = PositionExitMonitor.EDGE_HOLD_MAX_SECONDS
    result = await monitor._check_exit_conditions(_held(monitor, position, limit + 1))
    assert result.should_exit and result.reason == "timeout" and result.exit_size == 8


@pytest.mark.asyncio
@pytest.mark.parametrize("provider", [_fair(0.50), None], ids=["edge_gone", "no_live_price"])
async def test_without_a_live_edge_the_hold_time_still_sells(provider):
    monitor, position, book, _ = setup(reason="timeout", size=8, depth=100)
    monitor.fair_value_provider = provider  # 50 - 2 - 49 leaves no upside; None: unknown
    result = await monitor._check_exit_conditions(_held(monitor, position, 61))
    assert result.should_exit and result.reason == "timeout"


@pytest.mark.asyncio
async def test_the_stop_loss_is_not_delayed_by_an_open_edge():
    monitor, position, book, _ = setup(reason="stop_loss", size=8, depth=100)
    monitor.fair_value_provider = _fair(0.65)
    result = await monitor._check_exit_conditions(_held(monitor, position, 120))
    assert result.should_exit and result.reason == "stop_loss"


def test_the_hard_limit_is_never_shorter_than_the_hold_time():
    monitor, *_ = setup(reason="timeout")
    monitor.config.MAX_HOLD_TIME_SECONDS = 600
    assert monitor._edge_hold_limit() == 600


@pytest.mark.asyncio
async def test_the_hold_reads_the_streamed_price_when_the_checked_one_is_unavailable():
    # Live esports: the 1-second REST copy fails (boards 2+ s old), the stream has a price.
    monitor, position, book, _ = setup(reason="timeout", size=8, depth=100)
    monitor.fair_value_provider = _fair(None)
    monitor.set_hold_fair_value_provider(_fair(0.65))
    result = await monitor._check_exit_conditions(_held(monitor, position, 120))
    assert result.reason != "timeout" and not result.should_exit


@pytest.mark.asyncio
async def test_without_a_streamed_price_the_hold_time_sells():
    monitor, position, book, _ = setup(reason="timeout", size=8, depth=100)
    monitor.fair_value_provider = _fair(0.65)
    monitor.set_hold_fair_value_provider(_fair(None))
    result = await monitor._check_exit_conditions(_held(monitor, position, 61))
    assert result.should_exit and result.reason == "timeout"


@pytest.mark.asyncio
async def test_the_reason_a_stop_loss_fires_is_logged(caplog):
    monitor, position, book, _ = setup(reason="stop_loss", size=8, depth=100)
    with caplog.at_level("WARNING", logger="src.strategy.exit_monitor"):
        result = await monitor._check_exit_conditions(position)
    assert result.reason == "stop_loss"
    line = next(r.getMessage() for r in caplog.records if "stop_loss exit triggered" in r.getMessage())
    assert "TEST yes" in line and "past the stop" in line and "entry=50" in line
    caplog.clear()
    with caplog.at_level("WARNING", logger="src.strategy.exit_monitor"):
        await monitor._check_exit_conditions(position)  # already latched: logged once
    assert not [r for r in caplog.records if "exit triggered" in r.getMessage()]


def test_an_empty_bid_side_waits_five_seconds_before_a_stop():
    import config
    assert config.Config.EMPTY_BID_STOP_GRACE_SECONDS == 5.0
