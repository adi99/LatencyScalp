"""Exit rules: targets, stops, profit exits and fees."""
import asyncio
import time
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from src.strategy.exit_monitor import PositionExitMonitor
from tests.factories import make_exit_monitor, make_kalshi_client
from tests.strategy.exit_monitor.exit_orders_helpers import Book, Index, setup as _emergency_setup, setup
from tests.main.orchestration_helpers import _bot
from tests.storage.ledger_helpers import _executor_unsent_order_cleanup as _executor
from tests.strategy.exit_monitor.exit_rules_helpers import _monitor, _position


class TestLiveExitTargets:
    @pytest.mark.asyncio
    async def test_dashboard_keeps_the_last_verified_target_when_source_is_unavailable(self):
        from src.dashboard.exposure import exit_evidence

        monitor, _ = _monitor(53, 54, entry_price=52, target_price=58)
        position = {**_position(52), 'position_id': 'entry-1'}
        target = monitor.position_targets["TEST:yes"]
        assert 'verified_target' not in exit_evidence(monitor, position, [])

        async def verified(*_):
            target['price_evidence'] = {'verified': True, 'valid_until_monotonic': time.monotonic() + 1}
            return .7025

        monitor.fair_value_provider = verified
        await monitor._check_exit_conditions(position)
        evidence = exit_evidence(monitor, position, [])['verified_target']
        assert evidence['cents'] == pytest.approx(70.25)
        assert evidence['position_id'] == 'entry-1'
        assert evidence['valid_until'] > time.time()

        monitor.fair_value_provider = AsyncMock(return_value=None)
        await monitor._check_exit_conditions(position)
        evidence = exit_evidence(monitor, position, [])['verified_target']
        assert evidence['cents'] == pytest.approx(70.25)
        assert evidence['valid_until'] <= time.time()

    @pytest.mark.asyncio
    async def test_pinnacle_reversal_exits_before_stop_loss_and_min_hold(self):
        # Entered at 52 expecting 60; Pinnacle now says 45. The bid has not yet
        # fallen far enough to trip the stop, and the minimum hold is not reached.
        monitor, _calls = _monitor(51, 52, entry_price=52, target_price=60, fair_prob=0.45, min_hold=10.0)

        result = await monitor._check_exit_conditions(_position(52))

        assert result.should_exit
        assert result.reason == "edge_gone"
        assert result.exit_price == 51
        assert monitor.position_targets["TEST:yes"]["target_price"] == pytest.approx(45)

    @pytest.mark.asyncio
    async def test_target_follows_live_fair_value_while_edge_remains(self):
        # Pinnacle moved further our way: hold for the new, higher target.
        monitor, calls = _monitor(53, 54, entry_price=52, target_price=58, fair_prob=0.70)

        result = await monitor._check_exit_conditions(_position(52))

        assert not result.should_exit
        assert result.reason == "holding"
        assert calls == [("TEST", "yes")]
        assert monitor.position_targets["TEST:yes"]["target_price"] == pytest.approx(70)

    @pytest.mark.asyncio
    async def test_convergence_exit_takes_precedence_over_edge_gone(self):
        # Kalshi caught up with Pinnacle: both rules agree, and it is a convergence.
        monitor, _calls = _monitor(59, 60, entry_price=52, target_price=58, fair_prob=0.60)

        result = await monitor._check_exit_conditions(_position(52))

        assert result.should_exit
        assert result.reason == "convergence"

    @pytest.mark.asyncio
    async def test_missing_live_fair_value_keeps_last_target(self):
        monitor, _calls = _monitor(51, 52, entry_price=52, target_price=60, fair_prob=None)

        result = await monitor._check_exit_conditions(_position(52))

        assert not result.should_exit
        assert monitor.position_targets["TEST:yes"]["target_price"] == 60

    @pytest.mark.asyncio
    async def test_provider_failure_keeps_last_target(self):
        monitor, _calls = _monitor(51, 52, entry_price=52, target_price=60)

        async def failing(ticker, side):
            raise RuntimeError("feed down")

        monitor.fair_value_provider = failing

        result = await monitor._check_exit_conditions(_position(52))

        assert not result.should_exit
        assert monitor.position_targets["TEST:yes"]["target_price"] == 60

    @pytest.mark.asyncio
    @pytest.mark.parametrize("break_even_hold,expected", [(2.0, "break_even"), (5.0, "holding")])
    async def test_break_even_waits_for_its_configured_hold(self, break_even_hold, expected):
        # Held 3s with a profitable bid, far from the target.
        monitor, _calls = _monitor(58, 59, entry_price=52, target_price=70)
        monitor.config.BREAK_EVEN_MIN_HOLD_SECONDS = break_even_hold

        result = await monitor._check_exit_conditions(_position(52))

        assert result.reason == expected


def _monitor_stop_loss_reference(side, *, entry_bid, entry_ask=55, max_loss=5, depth=100):
    monitor, position, book, _index = _emergency_setup(side, "stop_loss", size=10, depth=depth)
    monitor.config.MAX_LOSS_CENTS = max_loss
    position["entry_price"] = entry_ask
    position["entry_time"] = datetime.now(timezone.utc) - timedelta(seconds=1)
    book.bid, book.ask = entry_bid, entry_ask
    monitor.position_targets.clear()
    monitor.register_position("TEST", side, entry_ask, 70, "entry-1")
    return monitor, position, book


class TestStopLossReference:
    """The stop-loss measures adverse bid movement, not the spread paid on entry."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("side", ["yes", "no"])
    @pytest.mark.parametrize("spread", [1, 3, 5])
    async def test_entry_spread_alone_never_triggers_stop(self, side, spread):
        # MAX_BID_ASK_SPREAD admits a 5c spread and MAX_LOSS_CENTS is 5c; the
        # position must not be stopped out merely for having crossed the spread.
        monitor, position, _book = _monitor_stop_loss_reference(side, entry_bid=55 - spread)
        condition = await monitor._check_exit_conditions(position)
        assert condition.reason != "stop_loss"
        assert not condition.should_exit

    @pytest.mark.asyncio
    @pytest.mark.parametrize("side", ["yes", "no"])
    @pytest.mark.parametrize("move,stops", [(4, False), (5, True), (8, True)])
    async def test_stop_triggers_on_bid_moving_max_loss_below_entry_bid(self, side, move, stops):
        monitor, position, book = _monitor_stop_loss_reference(side, entry_bid=50)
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
    async def test_stop_reference_never_exceeds_entry_price(self):
        # A bid at/above the entry price (e.g. the book improved before
        # registration) must not tighten the stop beyond the entry price.
        monitor, position, book = _monitor_stop_loss_reference("yes", entry_bid=58, entry_ask=55)
        assert monitor.position_targets["TEST:yes"]["entry_bid"] == 58
        book.bid, book.ask = 51, 53
        assert (await monitor._check_exit_conditions(position)).reason != "stop_loss"
        book.bid = 50
        assert (await monitor._check_exit_conditions(position)).reason == "stop_loss"

    @pytest.mark.asyncio
    async def test_explicit_entry_bid_overrides_book_lookup(self):
        monitor, position, book = _monitor_stop_loss_reference("yes", entry_bid=50)
        monitor.unregister_position('TEST', 'yes')
        monitor.register_position("TEST", "yes", 55, 70, "entry-1", entry_bid=52)
        book.bid, book.ask = 47, 52
        assert (await monitor._check_exit_conditions(position)).reason == "stop_loss"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("bid", [None, 0, 100, True, "50"])
    async def test_missing_entry_bid_falls_back_to_entry_price(self, bid):
        monitor, position, book = _monitor_stop_loss_reference("yes", entry_bid=bid)
        assert monitor.position_targets["TEST:yes"]["entry_bid"] is None
        book.bid, book.ask = 50, 52
        assert (await monitor._check_exit_conditions(position)).reason == "stop_loss"

    def test_book_lookup_errors_leave_entry_bid_unset(self):
        class BrokenBook(Book):
            def get_best_bid_ask(self, ticker, side):
                raise RuntimeError("book unavailable")

        monitor = PositionExitMonitor(
            SimpleNamespace(get_all_positions=AsyncMock(return_value=[])),
            BrokenBook("yes"), SimpleNamespace(), SimpleNamespace(), None, Index(),
        )
        monitor.register_position("TEST", "yes", 55, 70, "entry-1")
        assert monitor.position_targets["TEST:yes"]["entry_bid"] is None

    def test_reconciled_positions_use_entry_price_reference(self):
        target = {"entry_price": 55.0, "reconciled_from_exchange": True}
        assert PositionExitMonitor._stop_loss_reference(55.0, target) == 55.0

    @pytest.mark.asyncio
    @pytest.mark.parametrize('additional_order', [False, True])
    async def test_buy_fill_preserves_original_stop_when_average_cost_falls(self, additional_order):
        from tests.strategy.executor.reconciliation_helpers import _executor, _fill

        executor, monitor, metadata = await _executor()
        configured, _position, book = _monitor_stop_loss_reference('yes', entry_bid=49, entry_ask=50)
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


# --- Added lots and the stop reference -------------------------------------

def _averaged_up(**sizes):
    """First lot 10 @ 52 with bid 51; second lot 10 @ 61 with bid 60."""
    monitor, position, book = _monitor_stop_loss_reference("yes", entry_bid=51, entry_ask=52)
    book.bid, book.ask = 60, 61
    monitor.register_position("TEST", "yes", 56.5, 70, "entry-2", fill_price=61, **sizes)
    position.update(size=20, entry_price=56.5)
    return monitor, position, book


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


class TestExitStopsAndProfitSizing:
    """Added lots tighten the stop, profit exits sell what the bid holds, and a
breached stop without an executable bid is reported as an urgent exit."""

    @pytest.mark.asyncio
    async def test_averaging_up_weights_the_stop_toward_the_new_lot(self):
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
    async def test_averaging_down_never_loosens_the_stop(self):
        monitor, position, book = _monitor_stop_loss_reference("yes", entry_bid=51, entry_ask=52)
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
    def test_unknown_lot_sizes_use_the_tighter_reference(self, sizes):
        monitor, _position, _book = _averaged_up(**sizes)
        assert monitor.position_targets["TEST:yes"]["stop_reference"] == 60

    def test_added_lot_reference_falls_back_to_fill_price_without_a_bid(self):
        monitor, _position, book = _monitor_stop_loss_reference("yes", entry_bid=51, entry_ask=52)
        book.bid, book.ask = None, 61
        monitor.register_position(
            "TEST", "yes", 56.5, 70, "entry-2", fill_price=61, added_size=10, position_size=20,
        )
        assert monitor.position_targets["TEST:yes"]["stop_reference"] == 56

    @pytest.mark.asyncio
    async def test_buy_fill_passes_lot_size_and_price_to_the_stop(self):
        from tests.strategy.executor.reconciliation_helpers import _executor, _fill

        executor, monitor, metadata = await _executor()
        configured, _position, book = _monitor_stop_loss_reference("yes", entry_bid=49, entry_ask=50)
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

    @pytest.mark.asyncio
    async def test_convergence_sells_what_a_thin_bid_holds(self):
        monitor, position, book = _converged(depth=20)

        condition = await monitor._check_exit_conditions(position)

        assert condition.should_exit and not condition.maker
        assert (condition.reason, condition.exit_price, condition.exit_size) == ("convergence", 64, 20)
        await monitor._execute_exit(position, condition)
        order = monitor.executor.execute_trade.await_args.kwargs
        assert (order["action"], order["price"], order["size"]) == ("sell", 64, 20)

    @pytest.mark.asyncio
    async def test_convergence_with_full_depth_sells_the_whole_position(self):
        monitor, position, _book = _converged(depth=100)

        condition = await monitor._check_exit_conditions(position)

        assert condition.should_exit and condition.reason == "convergence"
        assert condition.exit_size is None
        await monitor._execute_exit(position, condition)
        assert monitor.executor.execute_trade.await_args.kwargs["size"] == 50

    @pytest.mark.asyncio
    async def test_bid_below_minimum_depth_still_blocks_taker_profit_exits(self):
        monitor, position, _book = _converged(depth=5)  # MIN_ORDERBOOK_DEPTH is 10

        condition = await monitor._check_exit_conditions(position)

        assert not condition.should_exit
        assert condition.reason == "fresh_orderbook_failed"

    @pytest.mark.asyncio
    async def test_maker_exit_rests_the_whole_position_without_bid_depth(self):
        monitor, position, _book = _converged(depth=5, maker=True)

        condition = await monitor._check_exit_conditions(position)

        assert condition.should_exit and condition.maker
        assert (condition.reason, condition.exit_price) == ("convergence", 65)
        await monitor._execute_exit(position, condition)
        order = monitor.executor.execute_trade.await_args.kwargs
        assert (order["size"], order["price"], order["post_only"]) == (50, 65, True)

    @pytest.mark.asyncio
    async def test_maker_exit_still_requires_a_sane_spread(self):
        monitor, position, book = _converged(depth=5, maker=True, bid=60, ask=70)
        monitor.fair_value_provider.return_value = .71

        condition = await monitor._check_exit_conditions(position)

        assert not condition.should_exit
        assert condition.reason == "fresh_orderbook_failed"

    @pytest.mark.asyncio
    async def test_partial_profit_exit_must_clear_the_minimum_on_its_own(self):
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
    async def test_break_even_sells_what_a_thin_bid_holds(self):
        monitor, position, _book = _converged(depth=12, bid=56, ask=58)
        monitor.fair_value_provider = AsyncMock(return_value=None)  # no known edge to hold for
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
    async def test_breached_stop_without_executable_bid_is_reported_urgent(self, bid, ask, breached, detail):
        monitor, position, book, _index = _emergency_setup("yes", "stop_loss", size=8, depth=100)
        monitor.config.EMPTY_BID_STOP_GRACE_SECONDS = 0
        book.bid, book.ask = bid, ask

        condition = await monitor._check_exit_conditions(position)

        assert not condition.should_exit
        if breached:
            assert condition.reason == "exit_liquidity_unavailable"
            assert condition.details.startswith(f"stop_loss: {detail}")
        else:
            assert condition.reason == "fresh_orderbook_failed"

    @pytest.mark.asyncio
    async def test_momentary_empty_bid_does_not_latch_a_stop(self):
        # Market makers pull their bids for a moment, then quote again above the stop.
        monitor, position, book, _index = _emergency_setup("yes", "stop_loss", size=8, depth=100)
        monitor.config.EMPTY_BID_STOP_GRACE_SECONDS = 2.0
        book.bid, book.ask = None, 50

        condition = await monitor._check_exit_conditions(position)

        assert condition.reason == "fresh_orderbook_failed"
        assert not position.get("urgent_exit")

        book.bid, book.ask = 48, 50
        condition = await monitor._check_exit_conditions(position)

        assert not condition.should_exit
        assert not position.get("urgent_exit")
        assert "TEST:yes" not in monitor._empty_bid_since

    @pytest.mark.asyncio
    async def test_bid_empty_past_the_grace_breaches_the_stop(self):
        monitor, position, book, _index = _emergency_setup("yes", "stop_loss", size=8, depth=100)
        monitor.config.EMPTY_BID_STOP_GRACE_SECONDS = 2.0
        book.bid, book.ask = None, 50
        await monitor._check_exit_conditions(position)
        monitor._empty_bid_since["TEST:yes"] -= 2.5  # still empty 2.5s later

        condition = await monitor._check_exit_conditions(position)

        assert condition.reason == "exit_liquidity_unavailable"
        assert condition.details.startswith("stop_loss: no bid in the book for 2.")
        assert position["urgent_exit"]["reason"] == "stop_loss"

    @pytest.mark.asyncio
    async def test_returning_bid_restarts_the_empty_bid_grace(self):
        monitor, position, book, _index = _emergency_setup("yes", "stop_loss", size=8, depth=100)
        monitor.config.EMPTY_BID_STOP_GRACE_SECONDS = 2.0
        book.bid, book.ask = None, 50
        await monitor._check_exit_conditions(position)
        monitor._empty_bid_since["TEST:yes"] -= 1.5
        book.bid, book.ask = 48, 50
        await monitor._check_exit_conditions(position)
        book.bid, book.ask = None, 50

        condition = await monitor._check_exit_conditions(position)

        assert condition.reason == "fresh_orderbook_failed"
        assert not position.get("urgent_exit")

    @pytest.mark.asyncio
    async def test_stale_bid_past_the_stop_without_an_ask_is_reported_urgent(self):
        # A stale book can only fall back to a two-sided last quote.
        monitor, position, book, _index = _emergency_setup("yes", "stop_loss", size=8, depth=100)
        book.bid, book.ask, book.age = 40, None, 30

        condition = await monitor._check_exit_conditions(position)

        assert condition.reason == "exit_liquidity_unavailable"
        assert "unexecutable bid 40" in condition.details

    @pytest.mark.asyncio
    async def test_unready_book_says_nothing_about_the_stop(self):
        monitor, position, book, _index = _emergency_setup("yes", "stop_loss", size=8, depth=100)
        book.bid, book.ask, book.ready = None, 50, False

        condition = await monitor._check_exit_conditions(position)

        assert condition.reason == "fresh_orderbook_failed"

    @pytest.mark.asyncio
    async def test_monitoring_loop_warns_and_sends_nothing_while_the_bid_is_gone(self, caplog):
        monitor, _position, book, _index = _emergency_setup("yes", "stop_loss", size=8, depth=100)
        monitor.config.EMPTY_BID_STOP_GRACE_SECONDS = 0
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


class TestProfitExitFees:
    """Convergence ignores the sunk entry fee; break-even still covers both fees."""

    @pytest.mark.asyncio
    async def test_convergence_ignores_sunk_entry_fee(self):
        monitor, position, book, _ = setup("yes", size=8, depth=100)
        monitor.fair_value_provider = AsyncMock(return_value=.65)
        position["entry_time"] = datetime.now(timezone.utc)
        book.bid, book.ask = 64, 66
        with_entry = monitor._calculate_net_profit(50, 64, 8, "yes", ticker="TEST")
        without_entry = monitor._calculate_net_profit(50, 64, 8, "yes", ticker="TEST", include_entry_fee=False)
        assert without_entry > with_entry
        # Profitable only once the sunk entry fee is excluded.
        monitor.config.MIN_NET_PROFIT_DOLLARS = (with_entry + without_entry) / 2
        condition = await monitor._check_exit_conditions(position)
        assert condition.should_exit and condition.reason == "convergence"

    @pytest.mark.asyncio
    async def test_break_even_still_requires_covering_both_fees(self):
        monitor, position, book, _ = setup("yes", size=8, depth=100)
        monitor.register_position("TEST", "yes", 50, 90, "entry-1")  # Far target: no convergence
        monitor.position_targets["TEST:yes"]["target_price"] = 90
        position["entry_time"] = datetime.now(timezone.utc)
        monitor.config.MIN_HOLD_TIME_SECONDS = 0
        monitor.config.BREAK_EVEN_MIN_HOLD_SECONDS = 0
        book.bid, book.ask = 51, 53
        with_entry = monitor._calculate_net_profit(50, 51, 8, "yes", ticker="TEST")
        without_entry = monitor._calculate_net_profit(50, 51, 8, "yes", ticker="TEST", include_entry_fee=False)
        monitor.config.MIN_NET_PROFIT_DOLLARS = (with_entry + without_entry) / 2
        condition = await monitor._check_exit_conditions(position)
        assert not (condition.should_exit and condition.reason == "break_even")


class TestEventDrivenExits:
    """Convergence reacts to book updates without minimum-hold or poll delays."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("side", ["yes"])
    async def test_early_convergence_requires_executable_profit(self, side):
        monitor, position, book, _ = setup(side, size=8, depth=100)
        monitor.fair_value_provider = AsyncMock(return_value=.67)
        position['entry_time'] = datetime.now(timezone.utc)
        book.bid, book.ask = 64, 66
        condition = await monitor._check_exit_conditions(position)
        assert condition.should_exit and condition.reason == 'convergence'
        assert condition.exit_price == 64
        monitor.config.MIN_NET_PROFIT_DOLLARS = 100
        assert not (await monitor._check_exit_conditions(position)).should_exit
        monitor.config.MIN_NET_PROFIT_DOLLARS = .01
        book.depth = 0
        assert not (await monitor._check_exit_conditions(position)).should_exit

    @pytest.mark.asyncio
    @pytest.mark.parametrize('message_type', ['orderbook_snapshot', 'orderbook_delta'])
    @pytest.mark.parametrize('side', ['yes'])
    async def test_book_update_wakes_worker_and_bursts_do_not_duplicate_exit(self, message_type, side):
        monitor, position, book, _ = setup(side, size=8, depth=100)
        monitor.fair_value_provider = AsyncMock(return_value=.65)
        monitor.config.EXIT_MONITOR_INTERVAL = 60
        position['entry_time'] = datetime.now(timezone.utc)
        book.bid, book.ask = 51, 53
        checked = asyncio.Event()
        submitted = asyncio.Event()
        release_submission = asyncio.Event()
        original_check = monitor._check_exit_conditions

        async def check(position):
            result = await original_check(position)
            checked.set()
            return result

        async def sell(**kwargs):
            submitted.set()
            await release_submission.wait()
            return 'exit-1'

        monitor._check_exit_conditions = check
        monitor.executor.execute_trade = AsyncMock(side_effect=sell)
        await monitor.start()
        try:
            await asyncio.wait_for(checked.wait(), 1)
            assert not monitor.executor.execute_trade.called
            book.bid, book.ask = 64, 66
            update = {'type': message_type, 'msg': {'market_ticker': 'TEST'}}
            monitor.on_orderbook_update(update)
            await asyncio.wait_for(submitted.wait(), 1)
            for _ in range(100):
                monitor.on_orderbook_update(update)
            checked.clear()
            next_pass = asyncio.Event()
            original_positions = monitor.position_manager.get_all_positions

            async def positions():
                next_pass.set()
                return await original_positions()

            monitor.position_manager.get_all_positions = positions
            release_submission.set()
            await asyncio.wait_for(next_pass.wait(), 1)
            assert monitor.executor.execute_trade.await_count == 1
            order = monitor.executor.execute_trade.await_args.kwargs
            assert (order['action'], order['side'], order['price']) == ('sell', side, 64)
            assert order['close_reason'] == 'convergence'
        finally:
            release_submission.set()
            await monitor.stop()
        assert monitor.monitor_task.done()
        monitor._orderbook_changed.clear()
        monitor.on_orderbook_update(update)
        assert not monitor._orderbook_changed.is_set()

    @pytest.mark.asyncio
    async def test_unrelated_market_does_not_wake_worker(self):
        monitor, _, _, _ = setup()
        monitor.running = True
        monitor.on_orderbook_update({'msg': {'market_ticker': 'OTHER'}})
        monitor.on_orderbook_update({'msg': {}})
        assert not monitor._orderbook_changed.is_set()

    @pytest.mark.asyncio
    async def test_periodic_fallback_checks_timeout_without_book_updates(self):
        monitor, _, _, _ = setup(reason='timeout', depth=100)
        monitor.config.EXIT_MONITOR_INTERVAL = .01
        submitted = asyncio.Event()

        async def sell(**kwargs):
            assert kwargs['close_reason'] == 'timeout'
            submitted.set()
            return 'exit-1'

        monitor.executor.execute_trade = AsyncMock(side_effect=sell)
        # First pass has no positions; the periodic fallback must discover them.
        position = monitor.position_manager.get_all_positions.return_value
        monitor.position_manager.get_all_positions.side_effect = [[], position]
        await monitor.start()
        try:
            await asyncio.wait_for(submitted.wait(), 1)
        finally:
            await monitor.stop()


class TestYesOnlyEntries:
    """YES-only entries at every admission boundary; NO exits remain supported."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize('outcome_count', [2, 3])
    async def test_no_opportunity_telemetry_removed_for_every_event_type(self, monkeypatch, outcome_count):
        bot = _bot()
        bot._evaluate_side_entry = AsyncMock()
        bot._capture_strategy_evaluation = AsyncMock()
        await bot._evaluate_opportunity('HOME', .2, 90, 20, 'Home',
            kalshi_yes_bid=89, kalshi_no_bid=19, outcome_count=outcome_count)
        bot._evaluate_side_entry.assert_not_awaited()
        bot._capture_strategy_evaluation.assert_awaited_once()
        evaluation = bot._capture_strategy_evaluation.await_args
        assert evaluation.kwargs["reason"] == "edge_below_threshold"
        assert "no_fee_adjusted_edge" not in evaluation.args[0]

    @pytest.mark.asyncio
    async def test_direct_no_entry_rejected_without_reservation(self):
        executor = await _executor()
        try:
            assert await executor.execute_trade(ticker='TEST', side='no', action='buy',
                price=20, size=10, edge=.2, sizing_edge=.2) is None
            assert executor.order_queue.empty()
            assert await executor.position_manager.get_pending_orders() == []
            assert executor.order_rejection_count == 1
        finally:
            await executor.ledger.close()

    @pytest.mark.asyncio
    async def test_queued_and_ranked_no_candidates_rejected_before_signal_lookup(self):
        bot = _bot()
        assert await bot._validate_queued_entry({'side': 'no'}) == 'yes_only_entries'
        assert await bot._revalidate_selective_opportunity(SimpleNamespace(side='no')) is None
        bot.pinnodds_feed.get_latest_pipeline_event.assert_not_called()
        bot.mapping_pipeline.get_fresh_fair_prob_for_ticker.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_executor_submission_validator_rejects_old_no_intent(self):
        executor = await _executor()
        try:
            assert await executor._validate_entry_submission({'action': 'buy', 'side': 'no'}) == 'yes_only_entries'
        finally:
            await executor.ledger.close()

    @pytest.mark.asyncio
    @pytest.mark.parametrize('action,reason', [('buy', 'yes_only_entries'), ('sell', 'yes_only_orders')])
    async def test_sdk_boundary_rejects_no_orders_without_token_wait_or_submission(self, action, reason):
        client = make_kalshi_client()
        client._execute_with_rate_limit = AsyncMock()
        client.client = SimpleNamespace(create_order_v2=AsyncMock())
        result = await client.create_order(ticker='TEST', side='no', action=action,
            count=10, no_price=20, client_order_id='client')
        assert result == {'error': reason, 'not_submitted': True}
        client._execute_with_rate_limit.assert_not_awaited()
        client.client.create_order_v2.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_existing_no_holding_cannot_be_sold_through_executor(self):
        executor = await _executor()
        try:
            await executor.position_manager.add_position('TEST', 'no', 10, 50, .1)
            order_id = await executor.execute_trade(ticker='TEST', side='no', action='sell',
                price=55, size=10, edge=0)
            assert order_id is None
            assert executor.order_queue.empty()
            assert await executor.position_manager.get_pending_orders() == []
            assert (await executor.position_manager.get_position('TEST', 'no'))['size'] == 10
            assert await executor._validate_entry_submission({'side': 'no', 'action': 'sell'}) == 'yes_only_orders'
        finally:
            await executor.ledger.close()

    @pytest.mark.asyncio
    async def test_no_exit_registration_decision_and_submission_disabled(self):
        from src.strategy.exit_monitor import PositionExitMonitor, ExitCondition
        monitor = make_exit_monitor()
        monitor.position_targets = {}
        monitor.pending_exit_orders = {}
        monitor.executor = SimpleNamespace(execute_trade=AsyncMock())
        assert monitor.register_position('TEST', 'no', 50, 65, 'entry') is False
        position = {'ticker': 'TEST', 'side': 'no', 'entry_price': 50, 'size': 10}
        assert monitor.register_reconciled_position(position) is False
        assert monitor.register_reconciled_pending_exit({
            'ticker': 'TEST', 'side': 'no', 'client_order_id': 'exit', 'action': 'sell'}) is False
        assert monitor.position_targets == monitor.pending_exit_orders == {}
        decision = await monitor._check_exit_conditions(position)
        assert not decision.should_exit and decision.reason == 'yes_only_orders'
        await monitor._execute_exit(position, ExitCondition(True, 60, 'timeout', 'forced'))
        monitor.executor.execute_trade.assert_not_awaited()
