"""The stop-loss measures adverse bid movement, not the spread paid on entry."""

from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from src.strategy.exit_monitor import PositionExitMonitor
from tests.test_emergency_exits import Book, Index, setup as _emergency_setup


def _monitor(side, *, entry_bid, entry_ask=55, max_loss=5, depth=100):
    monitor, position, book, _index = _emergency_setup(side, "stop_loss", size=10, depth=depth)
    monitor.config.MAX_LOSS_CENTS = max_loss
    position["entry_price"] = entry_ask
    position["entry_time"] = datetime.now() - timedelta(seconds=1)
    book.bid, book.ask = entry_bid, entry_ask
    monitor.position_targets.clear()
    monitor.register_position("TEST", side, entry_ask, 70, "entry-1")
    return monitor, position, book


@pytest.mark.asyncio
@pytest.mark.parametrize("side", ["yes", "no"])
@pytest.mark.parametrize("spread", [1, 3, 5])
async def test_entry_spread_alone_never_triggers_stop(side, spread):
    # MAX_BID_ASK_SPREAD admits a 5c spread and MAX_LOSS_CENTS is 5c; the
    # position must not be stopped out merely for having crossed the spread.
    monitor, position, _book = _monitor(side, entry_bid=55 - spread)
    condition = await monitor._check_exit_conditions(position)
    assert condition.reason != "stop_loss"
    assert not condition.should_exit


@pytest.mark.asyncio
@pytest.mark.parametrize("side", ["yes", "no"])
@pytest.mark.parametrize("move,stops", [(4, False), (5, True), (8, True)])
async def test_stop_triggers_on_bid_moving_max_loss_below_entry_bid(side, move, stops):
    monitor, position, book = _monitor(side, entry_bid=50)
    book.bid = 50 - move
    book.ask = book.bid + 5
    condition = await monitor._check_exit_conditions(position)
    if side == 'no':
        assert not condition.should_exit
        assert condition.reason == 'yes_only_orders'
        return
    else:
        assert (condition.reason == "stop_loss") is stops
    assert condition.should_exit is stops
    if stops:
        assert condition.exit_price == book.bid


@pytest.mark.asyncio
async def test_stop_reference_never_exceeds_entry_price():
    # A bid at/above the entry price (e.g. the book improved before
    # registration) must not tighten the stop beyond the entry price.
    monitor, position, book = _monitor("yes", entry_bid=58, entry_ask=55)
    assert monitor.position_targets["TEST:yes"]["entry_bid"] == 58
    book.bid, book.ask = 51, 53
    assert (await monitor._check_exit_conditions(position)).reason != "stop_loss"
    book.bid = 50
    assert (await monitor._check_exit_conditions(position)).reason == "stop_loss"


@pytest.mark.asyncio
async def test_explicit_entry_bid_overrides_book_lookup():
    monitor, position, book = _monitor("yes", entry_bid=50)
    monitor.register_position("TEST", "yes", 55, 70, "entry-1", entry_bid=52)
    book.bid, book.ask = 47, 52
    assert (await monitor._check_exit_conditions(position)).reason == "stop_loss"


@pytest.mark.asyncio
@pytest.mark.parametrize("bid", [None, 0, 100, True, "50"])
async def test_missing_entry_bid_falls_back_to_entry_price(bid):
    monitor, position, book = _monitor("yes", entry_bid=bid)
    assert monitor.position_targets["TEST:yes"]["entry_bid"] is None
    book.bid, book.ask = 50, 52
    assert (await monitor._check_exit_conditions(position)).reason == "stop_loss"


def test_book_lookup_errors_leave_entry_bid_unset():
    class BrokenBook(Book):
        def get_best_bid_ask(self, ticker, side):
            raise RuntimeError("book unavailable")

    monitor = PositionExitMonitor(
        SimpleNamespace(get_all_positions=AsyncMock(return_value=[])),
        BrokenBook("yes"), SimpleNamespace(), SimpleNamespace(), None, Index(),
    )
    monitor.register_position("TEST", "yes", 55, 70, "entry-1")
    assert monitor.position_targets["TEST:yes"]["entry_bid"] is None


def test_reconciled_positions_use_entry_price_reference():
    target = {"entry_price": 55.0, "reconciled_from_exchange": True}
    assert PositionExitMonitor._stop_loss_reference(55.0, target) == 55.0
