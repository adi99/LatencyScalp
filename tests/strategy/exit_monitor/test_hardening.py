"""Exit-monitor hardening and reconciliation."""
import logging
import time
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

import src.strategy.exit_monitor as exit_monitor_module
from src.strategy.exit_monitor import MAKER_EXIT_CANCEL_ESCALATE_AFTER, ExitCondition, PositionExitMonitor
from src.strategy.position_manager import PositionManager
from src.utils.orderbook_guard import OrderbookGuard, OrderbookValidation
from tests.factories import make_exit_monitor
from tests.strategy.exit_monitor.exit_orders_helpers import Book, setup as _emergency_setup
from tests.strategy.exit_monitor.exit_rules_helpers import _position as _maker_position
from tests.strategy.exit_monitor.exit_orders_helpers import _maker_monitor
from tests.strategy.exit_monitor.exit_orders_helpers import PM, _monitor_polymarket_min_order_size as _pm_monitor


# --- #5: exit state kept across restarts -----------------------------------

def _position_manager():
    return PositionManager(max_total_exposure=1000, max_correlated_exposure=1000)


def _exchange_row(size=10, cost_cents=500):
    """An exchange-derived row: no exit state, no target."""
    return {"ticker": "TEST", "side": "yes", "size": size, "total_cost_cents": cost_cents}


class _PMBook(Book):
    def get_depth(self, ticker, side, price):
        return self.depth


# --- #8: failed maker-exit cancels back off and escalate --------------------

def _resting_maker(cancel_results):
    # Stop loss applies (bid 46 is 5 below the 51 entry bid), so the
    # resting maker exit must be cancelled.
    monitor = _maker_monitor(46, 48, fair_prob=0.47)
    monitor.position_targets["TEST:yes"]["maker_exit_attempted"] = True
    monitor.executor = SimpleNamespace(cancel_resting_order=AsyncMock(side_effect=cancel_results))
    pending = ("exit-1", time.time())
    monitor.pending_exit_orders["TEST:yes"] = pending
    monitor.maker_exit_orders["TEST:yes"] = "exit-1"
    return monitor, pending


# --- A falling bid cancels a resting maker exit -----------------------------

async def _placed_maker_exit(caplog=None):
    """Converged at bid 58 / ask 61; a post-only sell rests at 60."""
    monitor = _maker_monitor(58, 61)
    monitor.executor = SimpleNamespace(
        execute_trade=AsyncMock(return_value="exit-1"),
        cancel_resting_order=AsyncMock(return_value=True),
    )
    position = _maker_position(52)
    condition = await monitor._check_exit_conditions(position)
    assert condition.maker and condition.exit_price == 60
    await monitor._execute_exit(position, condition)
    return monitor, position, monitor.pending_exit_orders["TEST:yes"]


class TestExitMonitorHardening:
    """Exit-monitor hardening: the stale-book fallback, exit state kept across
restarts, depth rechecks for every urgent exit, sales that would strand a
sub-minimum remainder, and backoff for failed maker-exit cancels."""

    # --- #4: stale-book fallback ------------------------------------------------

    @pytest.mark.asyncio
    @pytest.mark.parametrize("reason", ["stop_loss", "timeout"])
    async def test_unknown_book_age_is_not_a_stale_fallback(self, reason):
        monitor, position, book, _index = _emergency_setup("yes", reason)
        book.age = None

        condition = await monitor._check_exit_conditions(position)

        assert not condition.should_exit
        # Still reported as an urgent exit waiting for a usable book.
        assert condition.reason == "exit_liquidity_unavailable"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("reason", ["stop_loss", "timeout"])
    @pytest.mark.parametrize("age,max_age,falls_back", [
        (10, None, True),    # default limit is 30s
        (29.9, None, True),
        (40, None, False),
        (40, 60.0, True),
    ])
    async def test_stale_fallback_is_bounded_by_age(self, reason, age, max_age, falls_back):
        monitor, position, book, _index = _emergency_setup("yes", reason)
        if max_age is not None:
            monitor.config.STALE_EXIT_BID_MAX_AGE_SECONDS = max_age
        book.age = age

        condition = await monitor._check_exit_conditions(position)

        assert condition.should_exit is falls_back
        if falls_back:
            assert condition.reason == reason
            await monitor._execute_exit(position, condition)
            monitor.executor.execute_trade.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_execute_exit_rechecks_the_stale_age_limit(self):
        monitor, position, book, _index = _emergency_setup("yes", "stop_loss")
        book.age = 10
        condition = await monitor._check_exit_conditions(position)
        assert condition.should_exit

        book.age = 31  # aged past the limit before submission
        await monitor._execute_exit(position, condition)

        monitor.executor.execute_trade.assert_not_awaited()

    def test_stale_fallback_uses_the_flag_not_the_reason_text(self):
        monitor, _position, _book, _index = _emergency_setup("yes")
        assert not monitor._can_use_stale_price_for_forced_exit(
            OrderbookValidation(False, "Orderbook stale: age=5", age_seconds=5)
        )
        assert monitor._can_use_stale_price_for_forced_exit(
            OrderbookValidation(False, "anything", age_seconds=5, stale=True)
        )
        for age in (None, True, "5"):
            assert not monitor._can_use_stale_price_for_forced_exit(
                OrderbookValidation(False, "anything", age_seconds=age, stale=True)
            )

    @pytest.mark.parametrize("age,stale", [(10, True), (None, False)])
    def test_guard_flags_only_a_known_stale_age(self, age, stale):
        book = Book("yes", bid=48, ask=50, depth=100)
        book.age = age
        guard = OrderbookGuard(
            max_age_seconds=2, max_spread_dollars=0.05, min_depth=1, market_close_buffer_seconds=300,
        )
        validation = guard.validate(
            orderbook_manager=book, ticker="TEST", side="yes", action="sell", price=None, size=1,
        )
        assert not validation.ok and validation.stale is stale

    @pytest.mark.asyncio
    async def test_stop_reference_and_maker_attempt_survive_restart_and_reconciliation(self):
        manager = _position_manager()
        await manager.add_position("TEST", "yes", 10, 50, 0.1, pinnacle_target_price=65)
        monitor, position, book, _index = _emergency_setup("yes", "stop_loss", size=10)
        monitor.position_manager = manager
        monitor.position_targets.clear()
        book.bid, book.ask = 48, 50
        monitor.register_position("TEST", "yes", 50, 65, "entry-1")
        monitor.config.MAKER_EXITS_ENABLED = True
        await monitor._execute_exit(
            position, ExitCondition(True, 49, "convergence", "converged", maker=True),
        )
        saved = await manager.export_durable_state()

        # Restart: the ledger restores the positions, then the exchange snapshot
        # (which carries no exit state) replaces them.
        restarted = _position_manager()
        await restarted.restore_durable_state(saved)
        await restarted.replace_positions([_exchange_row()])
        [row] = await restarted.get_all_positions()
        assert (row["stop_reference"], row["maker_exit_attempted"]) == (48, True)
        assert row["pinnacle_target_price"] == 65

        fresh = PositionExitMonitor(restarted, book, SimpleNamespace(), monitor.config, None, None)
        assert fresh.register_reconciled_position(row)
        target = fresh.position_targets["TEST:yes"]
        assert fresh._stop_loss_reference(row["entry_price"], target) == 48
        assert target["maker_exit_attempted"] is True
        assert target["target_price"] == 65

    @pytest.mark.asyncio
    async def test_added_lot_stop_is_saved_with_the_position(self):
        manager = _position_manager()
        await manager.add_position("TEST", "yes", 10, 52, 0.1)
        monitor, _position, book, _index = _emergency_setup("yes", "stop_loss", size=10)
        monitor.position_manager = manager
        monitor.position_targets.clear()
        book.bid, book.ask = 51, 52
        monitor.register_position("TEST", "yes", 52, 70, "entry-1")
        await manager.add_position("TEST", "yes", 10, 61, 0.1)
        book.bid, book.ask = 60, 61
        monitor.register_position(
            "TEST", "yes", 56.5, 70, "entry-2", fill_price=61, added_size=10, position_size=20,
        )
        assert (await manager.get_position("TEST", "yes"))["stop_reference"] == 55.5

    @pytest.mark.asyncio
    async def test_snapshot_values_win_over_saved_exit_state(self):
        manager = _position_manager()
        await manager.add_position("TEST", "yes", 10, 50, 0.1, pinnacle_target_price=65)
        manager.set_exit_state("TEST", "yes", stop_reference=48)
        await manager.replace_positions([
            dict(_exchange_row(), stop_reference=47, pinnacle_target_price=70),
        ])
        [row] = await manager.get_all_positions()
        assert (row["stop_reference"], row["pinnacle_target_price"]) == (47, 70)
        assert "maker_exit_attempted" not in row

    def test_set_exit_state_rejects_unknown_fields_and_ignores_missing_positions(self):
        manager = _position_manager()
        manager.set_exit_state("NOPE", "yes", stop_reference=40)  # no position: no error
        with pytest.raises(ValueError):
            manager.set_exit_state("NOPE", "yes", entry_price=1)

    @pytest.mark.parametrize("value", [None, True, 0, 100, float("nan"), "48"])
    def test_invalid_saved_stop_reference_is_ignored(self, value):
        monitor, _position, _book, _index = _emergency_setup("yes")
        monitor.register_reconciled_position({
            "ticker": "TEST", "side": "yes", "size": 10, "entry_price": 50.0,
            "stop_reference": value, "maker_exit_attempted": "yes",
        })
        target = monitor.position_targets["TEST:yes"]
        assert "stop_reference" not in target
        assert "maker_exit_attempted" not in target

    def test_exit_state_write_failures_do_not_break_registration(self, caplog):
        monitor, _position, _book, _index = _emergency_setup("yes")
        monitor.position_manager = SimpleNamespace(set_exit_state=lambda *a, **k: 1 / 0)
        monitor.position_targets.clear()
        with caplog.at_level(logging.WARNING):
            monitor.register_position("TEST", "yes", 50, 65, "entry-1")
        assert "TEST:yes" in monitor.position_targets
        assert "Could not record exit state" in caplog.text

    # --- #6: every urgent exit rechecks depth before submission -----------------

    @pytest.mark.asyncio
    @pytest.mark.parametrize("depth,sent", [(3, 3), (0, None)])
    async def test_edge_gone_rechecks_bid_depth_before_submitting(self, depth, sent):
        monitor, position, book, _index = _emergency_setup("yes", "stop_loss", size=8, depth=100)
        book.bid, book.ask = 49, 51
        condition = ExitCondition(True, 49, "edge_gone", "edge gone", exit_size=8)

        book.depth = depth  # the bid thinned after the decision
        await monitor._execute_exit(position, condition)

        if sent is None:
            monitor.executor.execute_trade.assert_not_awaited()
        else:
            assert monitor.executor.execute_trade.await_args.kwargs["size"] == sent

    # --- #7: sales that would strand a sub-minimum remainder --------------------

    @pytest.mark.asyncio
    @pytest.mark.parametrize("held,bid_depth,sent", [
        (6, 3, None),    # raised to 6, fills 3, strands 3 (< 5): wait
        (10, 7, None),   # raised to 10, fills 7, strands 3: wait
        (12, 7, 7),      # leaves 5: fine
        (10, 10, 10),    # the bid takes it all
    ])
    async def test_profit_exit_waits_rather_than_strand_a_remainder(self, held, bid_depth, sent):
        monitor, executor = _pm_monitor()
        condition = ExitCondition(
            True, 47, "convergence", exit_size=min(held, bid_depth), bid_depth=bid_depth,
        )
        await monitor._execute_exit({"ticker": PM, "side": "yes", "size": held, "entry_price": 40}, condition)
        if sent is None:
            executor.execute_trade.assert_not_awaited()
        else:
            assert executor.execute_trade.await_args.kwargs["size"] == sent

    @pytest.mark.asyncio
    async def test_maker_exit_ignores_bid_depth_for_the_remainder_check(self):
        monitor, executor = _pm_monitor()
        condition = ExitCondition(True, 49, "convergence", maker=True, bid_depth=3)
        await monitor._execute_exit({"ticker": PM, "side": "yes", "size": 6, "entry_price": 40}, condition)
        assert executor.execute_trade.await_args.kwargs["size"] == 6

    @pytest.mark.asyncio
    async def test_urgent_exit_still_sells_and_warns_when_a_remainder_strands(self, caplog):
        monitor, executor = _pm_monitor()
        monitor.orderbook_manager = _PMBook("yes", bid=40, ask=42, depth=3)
        monitor.config = SimpleNamespace(ORDERBOOK_STALENESS_SECONDS=2)
        position = {"ticker": PM, "side": "yes", "size": 6, "entry_price": 48}

        with caplog.at_level(logging.WARNING):
            await monitor._execute_exit(position, ExitCondition(True, 40, "stop_loss", exit_size=3))

        assert executor.execute_trade.await_args.kwargs["size"] == 6
        assert "may leave 3.0 shares below the market minimum of 5.0" in caplog.text

    @pytest.mark.asyncio
    async def test_failed_cancel_backs_off_doubling_up_to_the_cap(self, monkeypatch, caplog):
        now = [1_000.0]
        monkeypatch.setattr(exit_monitor_module.time, "time", lambda: now[0])
        monitor, pending = _resting_maker([False] * 10)
        cancel = monitor.executor.cancel_resting_order

        async def supervise():
            await monitor._supervise_maker_exit(_maker_position(52), "TEST:yes", pending)

        with caplog.at_level(logging.WARNING):
            await supervise()
            await supervise()  # within the 1s backoff: not retried
            assert cancel.await_count == 1
            for delay in (1, 2, 4, 8):
                now[0] += delay - 0.01
                await supervise()
                now[0] += 0.01
                await supervise()
            assert cancel.await_count == MAKER_EXIT_CANCEL_ESCALATE_AFTER
            now[0] += 8  # capped at 8s
            await supervise()
            assert cancel.await_count == MAKER_EXIT_CANCEL_ESCALATE_AFTER + 1

        escalations = [r for r in caplog.records if r.levelno == logging.ERROR]
        assert len(escalations) == 1
        assert "could not be cancelled after 5 attempts" in escalations[0].getMessage()

    @pytest.mark.asyncio
    async def test_requested_cancel_logs_once_and_clears_failures(self, caplog):
        monitor, pending = _resting_maker([True, True, True])
        monitor.maker_cancel_failures = {"exit-1": (1, 0.0)}  # earlier failure, retry due

        with caplog.at_level(logging.INFO):
            for _ in range(3):
                await monitor._supervise_maker_exit(_maker_position(52), "TEST:yes", pending)

        assert "exit-1" not in monitor.maker_cancel_failures
        assert sum("Cancelling maker exit" in r.getMessage() for r in caplog.records) == 1

    @pytest.mark.asyncio
    async def test_cancel_bookkeeping_is_forgotten_when_the_exit_ends(self):
        monitor, pending = _resting_maker([False])
        await monitor._supervise_maker_exit(_maker_position(52), "TEST:yes", pending)
        assert "exit-1" in monitor.maker_cancel_failures

        monitor.clear_pending_exit("TEST", "exit-1", side="yes")

        assert "exit-1" not in monitor.maker_cancel_failures

    @pytest.mark.asyncio
    async def test_maker_exit_records_the_bid_it_gave_up(self):
        monitor, _position, _pending = await _placed_maker_exit()
        assert monitor.position_targets["TEST:yes"]["maker_exit_bid"] == 58

    @pytest.mark.asyncio
    @pytest.mark.parametrize("bid,ask", [(58, 61), (59, 61), (60, 62)])
    async def test_maker_exit_keeps_resting_while_the_bid_holds(self, bid, ask):
        monitor, position, pending = await _placed_maker_exit()
        monitor.orderbook_manager.bid, monitor.orderbook_manager.ask = bid, ask

        await monitor._supervise_maker_exit(position, "TEST:yes", pending)

        monitor.executor.cancel_resting_order.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_falling_bid_cancels_the_maker_exit_and_sells_at_the_bid(self, caplog):
        monitor, position, pending = await _placed_maker_exit()
        monitor.orderbook_manager.bid, monitor.orderbook_manager.ask = 57, 60

        with caplog.at_level(logging.INFO):
            await monitor._supervise_maker_exit(position, "TEST:yes", pending)

        # Cancelled on the first tick down, well before the 5s timeout.
        monitor.executor.cancel_resting_order.assert_awaited_once_with("exit-1")
        assert "bid fell from 58¢ to 57¢" in caplog.text

        # The cancellation's terminal update releases the position, and the next
        # check sells at the bid instead of trying another maker exit.
        monitor.clear_pending_exit("TEST", "exit-1", side="yes")
        condition = await monitor._check_exit_conditions(position)
        assert condition.should_exit and not condition.maker
        assert (condition.reason, condition.exit_price) == ("convergence", 57)

    @pytest.mark.asyncio
    async def test_a_stale_book_does_not_cancel_a_maker_exit_on_its_bid(self):
        monitor, position, pending = await _placed_maker_exit()
        monitor.orderbook_manager.bid, monitor.orderbook_manager.ask = 57, 60
        monitor.orderbook_manager.get_age_seconds = lambda ticker: 10.0

        await monitor._supervise_maker_exit(position, "TEST:yes", pending)

        monitor.executor.cancel_resting_order.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_maker_exit_without_a_recorded_bid_is_left_to_the_timeout(self):
        # E.g. restored after a restart: no placement bid to compare against.
        monitor, position, pending = await _placed_maker_exit()
        monitor.position_targets["TEST:yes"].pop("maker_exit_bid")
        monitor.orderbook_manager.bid, monitor.orderbook_manager.ask = 57, 60

        await monitor._supervise_maker_exit(position, "TEST:yes", pending)

        monitor.executor.cancel_resting_order.assert_not_awaited()


def _monitor():
    monitor = make_exit_monitor()
    monitor.position_targets = {}
    monitor.pending_exit_orders = {}
    return monitor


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


class TestExitMonitorReconciliation:
    def test_reconciled_positions_are_registered_for_exit_monitoring(self):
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

    def test_reconciled_open_sell_order_restores_pending_exit_block(self):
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

    @pytest.mark.asyncio
    async def test_timeout_can_exit_using_stale_last_known_bid(self):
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
    async def test_stop_loss_can_exit_using_stale_last_known_bid(self):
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
