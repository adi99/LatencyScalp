"""The stop-loss measures adverse bid movement, not the spread paid on entry."""

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from src.strategy.exit_monitor import PositionExitMonitor
from tests.test_emergency_exits import Book, Index, setup as _emergency_setup


def _monitor(side, *, entry_bid, entry_ask=55, max_loss=5, depth=100):
    monitor, position, book, _index = _emergency_setup(side, "stop_loss", size=10, depth=depth)
    monitor.config.MAX_LOSS_CENTS = max_loss
    position["entry_price"] = entry_ask
    position["entry_time"] = datetime.now(timezone.utc) - timedelta(seconds=1)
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
    monitor.unregister_position('TEST', 'yes')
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


@pytest.mark.asyncio
@pytest.mark.parametrize('additional_order', [False, True])
async def test_buy_fill_preserves_original_stop_when_average_cost_falls(additional_order):
    from tests.test_terminal_order_reconciliation import _executor, _fill

    executor, monitor, metadata = await _executor()
    configured, _position, book = _monitor('yes', entry_bid=49, entry_ask=50)
    monitor.config = configured.config
    monitor.orderbook_manager = book
    monitor.orderbook_guard = configured.orderbook_guard
    monitor.market_index = configured.market_index
    await executor.handle_fill_update(_fill(metadata, size=5))
    original_time = monitor.position_targets['TEST:yes']['entry_time']

    book.bid, book.ask = 44, 46
    if additional_order:
        metadata = dict(metadata, client_order_id='entry-2', order_id='exchange-2',
                        quantity=5, filled_size=0, applied_fill_size=0, fees_paid=0.)
        executor._store_order_metadata('entry-2', metadata)
        executor.order_metadata_by_order_id['exchange-2'] = metadata
    fill = _fill(metadata, trade_id='fill-2', size=5)
    fill.update(order_id=metadata['order_id'], yes_price_dollars='0.4000')
    await executor.handle_fill_update(fill)

    position = await executor.position_manager.get_position('TEST', 'yes')
    assert position['entry_price'] == 45
    target = monitor.position_targets['TEST:yes']
    assert target['entry_bid'] == 49
    assert target['entry_time'] == original_time
    assert monitor._stop_loss_reference(position['entry_price'], target) == 49
    assert (await monitor._check_exit_conditions(position)).reason == 'stop_loss'

    # A fully closed position must not pass its stop to the next trade.
    monitor.mark_position_closed('TEST', 'stop_loss', side='yes')
    monitor.register_position('TEST', 'yes', 46, 70, 'next-entry')
    assert monitor._stop_loss_reference(46, monitor.position_targets['TEST:yes']) == 44
