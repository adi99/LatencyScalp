"""Added lots tighten the stop, profit exits sell what the bid holds, and a
breached stop without an executable bid is reported as an urgent exit."""

from datetime import datetime, timedelta, timezone

import pytest
from unittest.mock import AsyncMock

from tests.test_emergency_exits import setup as _emergency_setup
from tests.test_stop_loss_reference import _monitor as _stop_monitor


# --- Added lots and the stop reference -------------------------------------

def _averaged_up(**sizes):
    """First lot 10 @ 52 with bid 51; second lot 10 @ 61 with bid 60."""
    monitor, position, book = _stop_monitor("yes", entry_bid=51, entry_ask=52)
    book.bid, book.ask = 60, 61
    monitor.register_position("TEST", "yes", 56.5, 70, "entry-2", fill_price=61, **sizes)
    position.update(size=20, entry_price=56.5)
    return monitor, position, book


@pytest.mark.asyncio
async def test_averaging_up_weights_the_stop_toward_the_new_lot():
    monitor, position, book = _averaged_up(added_size=10, position_size=20)
    target = monitor.position_targets["TEST:yes"]
    # (51 x 10 + 60 x 10) / 20; the first lot's 51 alone would stop only at 46.
    assert target["stop_reference"] == 55.5

    book.bid, book.ask = 51, 53
    assert (await monitor._check_exit_conditions(position)).reason != "stop_loss"
    book.bid = 50
    condition = await monitor._check_exit_conditions(position)
    assert condition.should_exit and condition.reason == "stop_loss"


@pytest.mark.asyncio
async def test_averaging_down_never_loosens_the_stop():
    monitor, position, book = _stop_monitor("yes", entry_bid=51, entry_ask=52)
    book.bid, book.ask = 47, 48
    monitor.register_position(
        "TEST", "yes", 50, 70, "entry-2", fill_price=48, added_size=10, position_size=20,
    )
    assert monitor.position_targets["TEST:yes"]["stop_reference"] == 51


@pytest.mark.parametrize("sizes", [
    {},
    {"added_size": None, "position_size": 20},
    {"added_size": 30, "position_size": 20},
    {"added_size": 0, "position_size": 20},
    {"added_size": True, "position_size": 20},
    {"added_size": float("nan"), "position_size": 20},
])
def test_unknown_lot_sizes_use_the_tighter_reference(sizes):
    monitor, _position, _book = _averaged_up(**sizes)
    assert monitor.position_targets["TEST:yes"]["stop_reference"] == 60


def test_added_lot_reference_falls_back_to_fill_price_without_a_bid():
    monitor, _position, book = _stop_monitor("yes", entry_bid=51, entry_ask=52)
    book.bid, book.ask = None, 61
    monitor.register_position(
        "TEST", "yes", 56.5, 70, "entry-2", fill_price=61, added_size=10, position_size=20,
    )
    assert monitor.position_targets["TEST:yes"]["stop_reference"] == 56


@pytest.mark.asyncio
async def test_buy_fill_passes_lot_size_and_price_to_the_stop():
    from tests.test_terminal_order_reconciliation import _executor, _fill

    executor, monitor, metadata = await _executor()
    configured, _position, book = _stop_monitor("yes", entry_bid=49, entry_ask=50)
    monitor.config = configured.config
    monitor.orderbook_manager = book
    monitor.orderbook_guard = configured.orderbook_guard
    monitor.market_index = configured.market_index
    await executor.handle_fill_update(_fill(metadata, size=5))

    book.bid, book.ask = 59, 60
    fill = _fill(metadata, trade_id="fill-2", size=5)
    fill.update(order_id=metadata["order_id"], yes_price_dollars="0.6000")
    await executor.handle_fill_update(fill)

    position = await executor.position_manager.get_position("TEST", "yes")
    assert position["size"] == 10
    # Lots of 5 referenced at 49 and 59.
    assert monitor.position_targets["TEST:yes"]["stop_reference"] == 54


# --- Profit exits sized to the bid -----------------------------------------

def _converged(size=50, depth=20, bid=64, ask=66, maker=False):
    """Entered at 50 (entry bid 48) with a 65 target; the mid is now at it."""
    monitor, position, book, _index = _emergency_setup("yes", "stop_loss", size=size, depth=depth)
    monitor.config.MAKER_EXITS_ENABLED = maker
    # A current price just above the ask keeps the separate edge-gone exit
    # inactive while this fixture tests convergence sizing and profit guards.
    monitor.fair_value_provider = AsyncMock(return_value=.67)
    book.bid, book.ask = bid, ask
    return monitor, position, book


@pytest.mark.asyncio
async def test_convergence_sells_what_a_thin_bid_holds():
    monitor, position, book = _converged(depth=20)

    condition = await monitor._check_exit_conditions(position)

    assert condition.should_exit and not condition.maker
    assert (condition.reason, condition.exit_price, condition.exit_size) == ("convergence", 64, 20)
    await monitor._execute_exit(position, condition)
    order = monitor.executor.execute_trade.await_args.kwargs
    assert (order["action"], order["price"], order["size"]) == ("sell", 64, 20)


@pytest.mark.asyncio
async def test_convergence_with_full_depth_sells_the_whole_position():
    monitor, position, _book = _converged(depth=100)

    condition = await monitor._check_exit_conditions(position)

    assert condition.should_exit and condition.reason == "convergence"
    assert condition.exit_size is None
    await monitor._execute_exit(position, condition)
    assert monitor.executor.execute_trade.await_args.kwargs["size"] == 50


@pytest.mark.asyncio
async def test_bid_below_minimum_depth_still_blocks_taker_profit_exits():
    monitor, position, _book = _converged(depth=5)  # MIN_ORDERBOOK_DEPTH is 10

    condition = await monitor._check_exit_conditions(position)

    assert not condition.should_exit
    assert condition.reason == "fresh_orderbook_failed"


@pytest.mark.asyncio
async def test_maker_exit_rests_the_whole_position_without_bid_depth():
    monitor, position, _book = _converged(depth=5, maker=True)

    condition = await monitor._check_exit_conditions(position)

    assert condition.should_exit and condition.maker
    assert (condition.reason, condition.exit_price) == ("convergence", 65)
    await monitor._execute_exit(position, condition)
    order = monitor.executor.execute_trade.await_args.kwargs
    assert (order["size"], order["price"], order["post_only"]) == (50, 65, True)


@pytest.mark.asyncio
async def test_maker_exit_still_requires_a_sane_spread():
    monitor, position, book = _converged(depth=5, maker=True, bid=60, ask=70)
    monitor.fair_value_provider.return_value = .71

    condition = await monitor._check_exit_conditions(position)

    assert not condition.should_exit
    assert condition.reason == "fresh_orderbook_failed"


@pytest.mark.asyncio
async def test_partial_profit_exit_must_clear_the_minimum_on_its_own():
    # 50 contracts at a 56 bid would clear $1; the 10 the bid holds do not.
    monitor, position, _book = _converged(depth=10, bid=56, ask=58)
    monitor.position_targets["TEST:yes"]["target_price"] = 57
    monitor.fair_value_provider.return_value = .59
    monitor.config.MIN_NET_PROFIT_DOLLARS = 1.0

    assert not (await monitor._check_exit_conditions(position)).should_exit

    _full = _converged(depth=100, bid=56, ask=58)
    full_monitor, full_position, _ = _full
    full_monitor.position_targets["TEST:yes"]["target_price"] = 57
    full_monitor.fair_value_provider.return_value = .59
    full_monitor.config.MIN_NET_PROFIT_DOLLARS = 1.0
    assert (await full_monitor._check_exit_conditions(full_position)).should_exit


@pytest.mark.asyncio
async def test_break_even_sells_what_a_thin_bid_holds():
    monitor, position, _book = _converged(depth=12, bid=56, ask=58)
    position["entry_time"] = datetime.now(timezone.utc) - timedelta(seconds=20)  # past MIN_HOLD (10s)

    condition = await monitor._check_exit_conditions(position)

    assert condition.should_exit and not condition.maker
    assert (condition.reason, condition.exit_price, condition.exit_size) == ("break_even", 56, 12)


# --- A breached stop with no executable bid --------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize("bid,ask,breached,detail", [
    (None, 50, True, "no bid in the book"),
    (0, 50, True, "no bid in the book"),
    (40, 40, True, "unexecutable bid 40"),   # crossed; 8 below the 48 entry bid
    (47, 47, False, None),                   # crossed, but within the stop
])
async def test_breached_stop_without_executable_bid_is_reported_urgent(bid, ask, breached, detail):
    monitor, position, book, _index = _emergency_setup("yes", "stop_loss", size=8, depth=100)
    book.bid, book.ask = bid, ask

    condition = await monitor._check_exit_conditions(position)

    assert not condition.should_exit
    if breached:
        assert condition.reason == "exit_liquidity_unavailable"
        assert condition.details.startswith(f"stop_loss: {detail}")
    else:
        assert condition.reason == "fresh_orderbook_failed"


@pytest.mark.asyncio
async def test_stale_bid_past_the_stop_without_an_ask_is_reported_urgent():
    # A stale book can only fall back to a two-sided last quote.
    monitor, position, book, _index = _emergency_setup("yes", "stop_loss", size=8, depth=100)
    book.bid, book.ask, book.age = 40, None, 30

    condition = await monitor._check_exit_conditions(position)

    assert condition.reason == "exit_liquidity_unavailable"
    assert "unexecutable bid 40" in condition.details


@pytest.mark.asyncio
async def test_unready_book_says_nothing_about_the_stop():
    monitor, position, book, _index = _emergency_setup("yes", "stop_loss", size=8, depth=100)
    book.bid, book.ask, book.ready = None, 50, False

    condition = await monitor._check_exit_conditions(position)

    assert condition.reason == "fresh_orderbook_failed"


@pytest.mark.asyncio
async def test_monitoring_loop_warns_and_sends_nothing_while_the_bid_is_gone(caplog):
    monitor, _position, book, _index = _emergency_setup("yes", "stop_loss", size=8, depth=100)
    book.bid, book.ask = None, 50
    monitor.running = True

    async def stop_after_one_pass():
        monitor.running = False

    monitor._wait_for_next_check = stop_after_one_pass
    with caplog.at_level("WARNING"):
        await monitor._monitoring_loop()

    assert "Urgent exit deferred" in caplog.text
    assert "stop_loss: no bid in the book" in caplog.text
    monitor.executor.execute_trade.assert_not_awaited()
