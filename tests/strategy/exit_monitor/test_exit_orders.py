"""Exit orders: emergency, maker and isolation."""

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
import asyncio
import time

import pytest

from src.dashboard.exposure import exit_evidence
from src.storage.ledger import TransactionalLedger
from src.strategy.exit_monitor import ExitCondition, MAKER_EXIT_CANCEL_GRACE_SECONDS
from src.strategy.position_manager import PositionManager
from src.strategy.urgent_exit import bounded_bid_plan
from tests.factories import make_executor
from tests.kalshi.async_client_helpers import client, _order
from tests.storage.ledger_helpers import _executor_unsent_order_cleanup as _executor
from tests.strategy.exit_monitor.exit_orders_helpers import _maker_monitor, setup
from tests.strategy.exit_monitor.exit_rules_helpers import _position


class TestEmergencyExits:
    """Offline emergency-exit liquidity and pending-order safety regressions."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("side", ["yes"])
    @pytest.mark.parametrize("reason", ["stop_loss", "timeout"])
    @pytest.mark.parametrize("size,depth,expected", [(2, 2, 2), (8, 2, 2), (8, 100, 8)])
    @pytest.mark.parametrize("constraint", ["depth", "wide_spread", "closing_soon"])
    async def test_emergency_ignores_entry_filters_and_sells_only_bid_liquidity(self, side, reason, size, depth, expected, constraint):
        monitor, position, book, index = setup(side, reason, size, depth)
        if constraint == "wide_spread":
            book.ask = 90
        if constraint == "closing_soon":
            index.closing = True
        condition = await monitor._check_exit_conditions(position)
        assert condition.should_exit
        assert condition.reason == reason
        assert condition.exit_price == book.bid
        assert condition.exit_size == expected
        await monitor._execute_exit(position, condition)
        order = monitor.executor.execute_trade.await_args.kwargs
        assert order["action"] == "sell"
        assert order["side"] == side
        assert order["price"] == book.bid
        assert order["size"] == expected
        assert order["close_reason"] == reason
        assert order["exit_monitor"] is monitor
        assert book.depth_calls == [("TEST", side, book.bid)] * 2
        assert f"TEST:{side}" in monitor.position_targets
        assert f"TEST:{side}" in monitor.pending_exit_orders
        assert monitor.exits_executed == 0  # Submission is not a closed position.
        assert position["size"] == size  # Fill accounting belongs to the executor.

    @pytest.mark.asyncio
    @pytest.mark.parametrize("side", ["yes"])
    @pytest.mark.parametrize("reason", ["stop_loss", "timeout"])
    async def test_minimum_hold_never_delays_emergency(self, side, reason):
        monitor, position, book, index = setup(side, reason)
        monitor.config.MIN_HOLD_TIME_SECONDS = 1000
        book.ask = 90
        index.closing = True
        condition = await monitor._check_exit_conditions(position)
        assert condition.should_exit
        assert condition.reason == reason

    @pytest.mark.asyncio
    @pytest.mark.parametrize("side", ["yes"])
    @pytest.mark.parametrize("reason", ["stop_loss", "timeout"])
    @pytest.mark.parametrize("depth", [None, "2", True, float("nan"), float("inf"), RuntimeError("unavailable")])
    async def test_unknown_bid_liquidity_defers_and_retains_monitoring(self, side, reason, depth):
        monitor, position, book, _ = setup(side, reason, depth=depth)
        condition = await monitor._check_exit_conditions(position)
        assert not condition.should_exit
        assert condition.reason == "exit_liquidity_unavailable"
        assert reason in condition.details
        await monitor._execute_exit(position, condition)
        monitor.executor.execute_trade.assert_not_awaited()
        assert f"TEST:{side}" in monitor.position_targets
        assert monitor.pending_exit_orders == {}
        book.depth = 1
        assert (await monitor._check_exit_conditions(position)).exit_size == 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize("side", ["yes"])
    @pytest.mark.parametrize("depth", [0, -1, 0.005])
    async def test_less_than_minimum_contract_bid_depth_defers(self, side, depth):
        monitor, position, _, _ = setup(side, depth=depth)
        condition = await monitor._check_exit_conditions(position)
        assert not condition.should_exit
        assert condition.reason == "exit_liquidity_empty"
        assert f"TEST:{side}" in monitor.position_targets

    @pytest.mark.asyncio
    async def test_missing_depth_api_defers_without_assuming_full_liquidity(self):
        monitor, position, book, _ = setup()
        monitor.orderbook_manager = SimpleNamespace(
            is_ready=book.is_ready, get_age_seconds=book.get_age_seconds,
            get_best_bid_ask=book.get_best_bid_ask,
        )
        condition = await monitor._check_exit_conditions(position)
        assert not condition.should_exit
        assert condition.reason == "exit_liquidity_unavailable"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("side", ["yes"])
    @pytest.mark.parametrize("age", [0.5, 10, None])
    @pytest.mark.parametrize("bid,ask", [(None, 60), (None, None), (44, 44), (60, 44), (0, 60), (44, 100)])
    async def test_missing_or_unstructured_quote_never_forces_an_exit(self, side, age, bid, ask):
        monitor, position, book, _ = setup(side, "timeout")
        book.age, book.bid, book.ask = age, bid, ask
        condition = await monitor._check_exit_conditions(position)
        assert not condition.should_exit
        assert condition.reason == "exit_liquidity_unavailable"
        assert "timeout" in condition.details
        assert book.depth_calls == []
        assert f"TEST:{side}" in monitor.position_targets
        assert monitor.pending_exit_orders == {}

    @pytest.mark.asyncio
    @pytest.mark.parametrize("side", ["yes"])
    @pytest.mark.parametrize("reason", ["stop_loss", "timeout"])
    @pytest.mark.parametrize("age", [10])  # an unknown age is not stale: see test_exit_monitor_hardening.py
    async def test_existing_stale_structured_policy_keeps_emergency_partial_exits(self, side, reason, age):
        monitor, position, book, index = setup(side, reason)
        book.age, book.ask, index.closing = age, 90, True
        condition = await monitor._check_exit_conditions(position)
        assert condition.should_exit
        assert condition.reason == reason
        assert condition.exit_size == 2
        book.ready = False  # Resync/snapshot failure is not merely staleness.
        assert not (await monitor._check_exit_conditions(position)).should_exit

    @pytest.mark.asyncio
    @pytest.mark.parametrize("side", ["yes"])
    @pytest.mark.parametrize("failure", ["depth", "wide_spread", "closing_soon", "stale", "min_hold", "none"])
    @pytest.mark.parametrize("profit_reason", ["convergence", "break_even"])
    async def test_ordinary_profit_taking_keeps_filters_and_full_position_size(self, side, failure, profit_reason):
        monitor, position, book, index = setup(side, depth=100)
        position["entry_time"] = datetime.now(timezone.utc) - timedelta(seconds=20)
        book.bid, book.ask = 65, 67
        if profit_reason == "break_even":
            monitor.position_targets[f"TEST:{side}"]["target_price"] = 80
        # Convergence now requires a fresh fair value, not only a cached target.
        # Break-even sells only without a known edge, so there it has no live price.
        monitor.set_fair_value_provider(AsyncMock(return_value=None if profit_reason == 'break_even' else .65))
        # Isolate discretionary profit filters from the independent risk-reducing exit.
        monitor.config.EDGE_GONE_EXIT_CENTS = -100
        if failure == "depth":
            book.depth = 2
        elif failure == "wide_spread":
            book.ask = 90
        elif failure == "closing_soon":
            index.closing = True
        elif failure == "stale":
            book.age = 10
        elif failure == "min_hold":
            position["entry_time"] = datetime.now(timezone.utc)
        condition = await monitor._check_exit_conditions(position)
        if failure == "none" or (failure == "min_hold" and profit_reason == "convergence"):
            assert condition.should_exit
            assert condition.reason == profit_reason
            assert condition.exit_size is None
            await monitor._execute_exit(position, condition)
            assert monitor.executor.execute_trade.await_args.kwargs["size"] == position["size"]
        else:
            assert not condition.should_exit
            monitor.executor.execute_trade.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("side", ["yes"])
    @pytest.mark.parametrize("new_depth,expected", [(1, 1), (0, None), (None, None), (100, 2)])
    async def test_emergency_rechecks_depth_before_submission(self, side, new_depth, expected):
        monitor, position, book, _ = setup(side)
        condition = await monitor._check_exit_conditions(position)
        book.depth = new_depth
        await monitor._execute_exit(position, condition)
        if expected is None:
            monitor.executor.execute_trade.assert_not_awaited()
            assert monitor.pending_exit_orders == {}
        else:
            assert monitor.executor.execute_trade.await_args.kwargs["size"] == expected
        assert f"TEST:{side}" in monitor.position_targets

    @pytest.mark.asyncio
    @pytest.mark.parametrize("side", ["yes"])
    async def test_partial_liquidation_resumes_after_accounting_releases_pending(self, side):
        monitor, position, _, _ = setup(side, size=3)
        condition = await monitor._check_exit_conditions(position)
        await monitor._execute_exit(position, condition)
        await monitor._execute_exit(position, condition)
        assert monitor.executor.execute_trade.await_count == 1
        # Simulate confirmed fill accounting; monitor must never adjust size itself.
        position["size"] = 1
        monitor.clear_pending_exit("TEST", "exit-1", side=side)
        condition = await monitor._check_exit_conditions(position)
        assert condition.exit_size == 1
        await monitor._execute_exit(position, condition)
        assert monitor.executor.execute_trade.await_args.kwargs["size"] == 1
        assert f"TEST:{side}" in monitor.position_targets

    @pytest.mark.asyncio
    @pytest.mark.parametrize("change", ["resync", "missing_bid", "stale_missing_ask", "crossed"])
    async def test_quote_becoming_unstructured_before_submission_defers(self, change):
        monitor, position, book, _ = setup()
        condition = await monitor._check_exit_conditions(position)
        if change == "resync":
            book.ready = False
        elif change == "missing_bid":
            book.bid = None
        elif change == "stale_missing_ask":
            book.age = 10
            book.ask = None
        else:
            book.ask = book.bid
        await monitor._execute_exit(position, condition)
        monitor.executor.execute_trade.assert_not_awaited()
        assert monitor.pending_exit_orders == {}
        assert "TEST:yes" in monitor.position_targets

    @pytest.mark.asyncio
    async def test_unavailable_snapshot_with_stale_in_exception_is_not_stale_fallback(self):
        monitor, position, book, _ = setup()

        def unavailable(ticker):
            raise RuntimeError("stale snapshot lookup failed")

        book.is_ready = unavailable
        condition = await monitor._check_exit_conditions(position)
        assert not condition.should_exit
        assert condition.reason == "fresh_orderbook_failed"
        assert book.depth_calls == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize("side", ["yes"])
    @pytest.mark.parametrize(
        "pending",
        [("terminal-unreconciled", 0.0), "unexpected-pending-shape"],
    )
    async def test_monitor_never_expires_pending_exit_by_age(self, monkeypatch, side, pending):
        monitor, position, _, _ = setup(side)
        key = f"TEST:{side}"
        monitor.pending_exit_orders[key] = pending
        monitor.running = True
        monitor._check_exit_conditions = AsyncMock()

        async def finish_iteration():
            monitor.running = False

        monkeypatch.setattr(monitor, "_wait_for_next_check", finish_iteration)
        await monitor._monitoring_loop()
        assert monitor.pending_exit_orders[key] == pending
        assert key in monitor.position_targets
        monitor._check_exit_conditions.assert_awaited_once_with(position, urgent_only=True)
        monitor.executor.execute_trade.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("failure", [None, RuntimeError("offline rejected")])
    async def test_failed_submission_keeps_monitoring_without_pending_exit(self, failure):
        monitor, position, _, _ = setup()
        monitor.executor.execute_trade = AsyncMock(return_value=None, side_effect=failure)
        await monitor._execute_exit(position, await monitor._check_exit_conditions(position))
        assert monitor.pending_exit_orders == {}
        assert "TEST:yes" in monitor.position_targets
        assert monitor.exits_executed == 0

    @pytest.mark.parametrize("side", ["yes"])
    @pytest.mark.parametrize("target", [None, 65.875])
    def test_reconciled_position_preserves_fractional_basis_and_target(self, side, target):
        monitor, position, _, _ = setup(side)
        position.update(entry_price=50.625, pinnacle_target_price=target)
        assert monitor.register_reconciled_position(position)
        restored = monitor.position_targets[f"TEST:{side}"]
        assert restored["entry_price"] == 50.625
        assert restored["target_price"] == (50.625 if target is None else target)
        assert isinstance(restored["entry_price"], float)
        assert isinstance(restored["target_price"], float)
        assert restored["entry_time"] == position["entry_time"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("side", ["yes"])
    async def test_fractional_reconciled_target_is_not_rounded_into_convergence(self, side):
        monitor, position, book, _ = setup(side, depth=100)
        position.update(
            entry_price=50.625, pinnacle_target_price=65.5,
            entry_time=datetime.now(timezone.utc) - timedelta(seconds=20),
        )
        monitor.register_reconciled_position(position)
        monitor.config.CONVERGENCE_THRESHOLD_CENTS = 0.25
        # Mid 65 is 0.5c short of the 65.5 target; it would only count as
        # converged if the target were truncated to 65.
        book.bid, book.ask = 64, 66
        condition = await monitor._check_exit_conditions(position)
        assert condition.reason == "break_even"  # Not convergence to a truncated 65.

    @pytest.mark.asyncio
    @pytest.mark.parametrize("side", ["yes"])
    @pytest.mark.parametrize("missing", ["snapshot", "manager", "bid"])
    async def test_timeout_missing_fresh_book_reports_liquidity_and_keeps_pending(self, side, missing):
        monitor, position, book, _ = setup(side, "timeout")
        key = f"TEST:{side}"
        pending = ("terminal-unreconciled", 0.0)
        monitor.pending_exit_orders[key] = pending
        if missing == "snapshot":
            book.ready = False
        elif missing == "manager":
            monitor.orderbook_manager = None
        else:
            book.bid = None
        condition = await monitor._check_exit_conditions(position)
        assert not condition.should_exit
        assert condition.reason == "exit_liquidity_unavailable"
        assert "timeout" in condition.details
        assert "retaining monitoring and pending exits" in condition.details
        await monitor._execute_exit(position, condition)
        monitor.executor.execute_trade.assert_not_awaited()
        assert monitor.pending_exit_orders[key] == pending
        assert key in monitor.position_targets

    @pytest.mark.asyncio
    @pytest.mark.parametrize("side", ["yes"])
    @pytest.mark.parametrize("reason", ["stop_loss", "timeout"])
    @pytest.mark.parametrize("depth", [2, 100])
    async def test_fresh_bid_only_book_can_liquidate_emergency(self, side, reason, depth):
        monitor, position, book, _ = setup(side, reason, depth=depth)
        book.ask = None
        condition = await monitor._check_exit_conditions(position)
        assert condition.should_exit
        assert condition.reason == reason
        assert condition.exit_price == book.bid
        assert condition.exit_size == min(position["size"], depth)
        await monitor._execute_exit(position, condition)
        order = monitor.executor.execute_trade.await_args.kwargs
        assert (order["side"], order["action"], order["price"], order["size"]) == (
            side, "sell", book.bid, condition.exit_size,
        )
        assert f"TEST:{side}" in monitor.position_targets

    @pytest.mark.asyncio
    @pytest.mark.parametrize("side", ["yes"])
    @pytest.mark.parametrize("age", [10, None])
    async def test_stale_bid_only_book_does_not_relax_existing_structure_policy(self, side, age):
        monitor, position, book, _ = setup(side, "timeout")
        book.age, book.ask = age, None
        condition = await monitor._check_exit_conditions(position)
        assert not condition.should_exit
        assert condition.reason == "exit_liquidity_unavailable"
        assert book.depth_calls == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize("side", ["yes"])
    async def test_bid_only_book_does_not_enable_ordinary_profit_taking(self, side):
        monitor, position, book, _ = setup(side, depth=100)
        position["entry_time"] = datetime.now(timezone.utc) - timedelta(seconds=20)
        book.bid, book.ask = 65, None
        condition = await monitor._check_exit_conditions(position)
        assert not condition.should_exit
        assert condition.reason == "fresh_orderbook_failed"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("side", ["yes"])
    @pytest.mark.parametrize("reason", ["stop_loss", "timeout"])
    @pytest.mark.parametrize("missing", ["depth", "empty_depth", "bid"])
    async def test_monitor_warns_when_urgent_exit_is_deferred(self, monkeypatch, caplog, side, reason, missing):
        monitor, position, book, _ = setup(side, reason)
        if missing == "depth":
            book.depth = None
        elif missing == "empty_depth":
            book.depth = 0
        else:
            book.bid = None
            # With no bid a stop cannot be inferred, but timeout remains known.
            position["entry_time"] = datetime.now(timezone.utc) - timedelta(seconds=120)
            reason = "timeout"
        monitor.running = True

        async def finish_iteration():
            monitor.running = False

        monkeypatch.setattr(monitor, "_wait_for_next_check", finish_iteration)
        with caplog.at_level("WARNING", logger="src.strategy.exit_monitor"):
            await monitor._monitoring_loop()
        warnings = [record.getMessage() for record in caplog.records if record.levelname == "WARNING"]
        assert any(f"Urgent exit deferred for TEST {side}" in message and reason in message for message in warnings)
        monitor.executor.execute_trade.assert_not_awaited()
        assert f"TEST:{side}" in monitor.position_targets
        assert monitor.pending_exit_orders == {}


class TestMakerExits:
    """Maker (post-only) exits: price choice, supervision, submission and rejection."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("bid,ask,expected", [(58, 61, 60), (59, 60, 60)])
    async def test_converged_exit_rests_inside_the_spread_without_crossing(self, bid, ask, expected):
        monitor = _maker_monitor(bid, ask)

        result = await monitor._check_exit_conditions(_position(52))

        assert result.should_exit and result.maker
        assert result.reason == "convergence"
        # One tick inside the ask when that stays above the bid, else join the ask.
        assert result.exit_price == expected

    @pytest.mark.asyncio
    async def test_maker_exits_disabled_or_already_tried_sell_at_the_bid(self):
        disabled = _maker_monitor(58, 61, enabled=False)
        tried = _maker_monitor(58, 61)
        tried.position_targets["TEST:yes"]["maker_exit_attempted"] = True

        for monitor in (disabled, tried):
            result = await monitor._check_exit_conditions(_position(52))
            assert result.should_exit and not result.maker
            assert (result.reason, result.exit_price) == ("convergence", 58)

    @pytest.mark.asyncio
    async def test_urgent_exits_never_rest(self):
        # Stop loss: bid fell 5 from the 51 entry bid.
        monitor = _maker_monitor(46, 48, fair_prob=0.47)

        result = await monitor._check_exit_conditions(_position(52))

        assert result.should_exit and not result.maker
        assert result.reason == "stop_loss"

    @pytest.mark.asyncio
    async def test_maker_exit_submits_expiring_post_only_sell_and_is_tracked(self):
        monitor = _maker_monitor(58, 61)
        monitor.executor = SimpleNamespace(execute_trade=AsyncMock(return_value="exit-1"))
        condition = ExitCondition(True, 60, "convergence", "converged", maker=True)

        before = time.time()
        await monitor._execute_exit(_position(52), condition)

        kwargs = monitor.executor.execute_trade.await_args.kwargs
        assert kwargs["action"] == "sell" and kwargs["price"] == 60 and kwargs["size"] == 10
        assert kwargs["post_only"] is True
        assert before + 5 <= kwargs["expiration_ts"] <= time.time() + 6
        assert monitor.pending_exit_orders["TEST:yes"][0] == "exit-1"
        assert monitor.maker_exit_orders["TEST:yes"] == "exit-1"
        assert monitor.position_targets["TEST:yes"]["maker_exit_attempted"] is True

    @pytest.mark.asyncio
    async def test_taker_exit_passes_no_maker_arguments(self):
        monitor = _maker_monitor(58, 61, enabled=False)
        monitor.executor = SimpleNamespace(execute_trade=AsyncMock(return_value="exit-1"))

        await monitor._execute_exit(_position(52), ExitCondition(True, 58, "convergence", "converged"))

        assert "post_only" not in monitor.executor.execute_trade.await_args.kwargs
        assert "TEST:yes" not in monitor.maker_exit_orders

    @pytest.mark.asyncio
    @pytest.mark.parametrize("bid,ask,age,cancels", [
        (58, 61, 1.0, False),   # still converged: keep resting
        (46, 48, 1.0, True),    # stop loss while resting: cancel first
        (58, 61, 5 + MAKER_EXIT_CANCEL_GRACE_SECONDS + 1, True),  # past expiry
    ])
    async def test_resting_maker_exit_is_supervised(self, bid, ask, age, cancels):
        monitor = _maker_monitor(bid, ask, fair_prob=0.60 if bid > 50 else 0.47)
        monitor.position_targets["TEST:yes"]["maker_exit_attempted"] = True
        monitor.executor = SimpleNamespace(cancel_resting_order=AsyncMock(return_value=True))
        pending = ("exit-1", time.time() - age)
        monitor.pending_exit_orders["TEST:yes"] = pending
        monitor.maker_exit_orders["TEST:yes"] = "exit-1"

        assert monitor._is_maker_exit("TEST:yes", pending)
        await monitor._supervise_maker_exit(_position(52), "TEST:yes", pending)

        if cancels:
            monitor.executor.cancel_resting_order.assert_awaited_once_with("exit-1")
        else:
            monitor.executor.cancel_resting_order.assert_not_awaited()

    def test_ended_maker_exit_releases_both_blocks(self):
        monitor = _maker_monitor(58, 61)
        monitor.pending_exit_orders["TEST:yes"] = ("exit-1", time.time())
        monitor.maker_exit_orders["TEST:yes"] = "exit-1"

        monitor.clear_pending_exit("TEST", "exit-1", side="yes")

        assert "TEST:yes" not in monitor.pending_exit_orders
        assert "TEST:yes" not in monitor.maker_exit_orders

    def test_restored_pending_exit_is_not_treated_as_maker(self):
        monitor = _maker_monitor(58, 61)
        assert not monitor._is_maker_exit("TEST:yes", ("restored", time.time()))

    @pytest.mark.asyncio
    async def test_executor_rejects_post_only_buys_and_non_expiring_sells(self):
        executor = await _executor()
        with pytest.raises(ValueError):
            await executor.execute_trade(
                ticker="T", side="yes", action="buy", price=40, size=1, edge=.1,
                sizing_edge=.1, post_only=True, expiration_ts=int(time.time()) + 5,
            )
        with pytest.raises(ValueError):
            await executor.execute_trade(
                ticker="T", side="yes", action="sell", price=60, size=1, edge=0.0, post_only=True,
            )

    @pytest.mark.asyncio
    async def test_executor_submits_post_only_exit_as_expiring_resting_order(self):
        executor = await _executor()
        executor.submissions_enabled = True
        executor.use_batch = True  # maker exits must bypass batching
        executor.kalshi_client.create_order = AsyncMock(
            return_value={"order": {"order_id": "ex-1", "status": "resting"}},
        )
        executor.kalshi_client.queue_order = AsyncMock()
        expiry = int(time.time()) + 5
        request = {
            "ticker": "TEST", "side": "yes", "action": "sell", "price": 60, "size": 3,
            "edge": 0.0, "sizing_edge": None, "pinnacle_price": 0.0, "kalshi_price": 0.6,
            "client_order_id": "exit-1", "exit_monitor": None, "close_reason": "convergence",
            "execution_context": {}, "post_only": True, "expiration_ts": expiry,
        }
        executor._store_order_metadata("exit-1", {
            "client_order_id": "exit-1", "order_id": None, "ticker": "TEST", "side": "yes",
            "action": "sell", "price": 60, "quantity": 3, "filled_size": 0, "fees_paid": 0.0,
            "execution_context": {}, "post_only": True, "expiration_ts": expiry,
        })

        await executor._process_order(request)

        executor.kalshi_client.queue_order.assert_not_awaited()
        kwargs = executor.kalshi_client.create_order.await_args.kwargs
        assert kwargs["time_in_force"] == "good_till_canceled"
        assert kwargs["post_only"] is True and kwargs["expiration_ts"] == expiry
        assert executor.trade_metadata["exit-1"]["order_id"] == "ex-1"

    @pytest.mark.asyncio
    async def test_cancel_resting_order_cancels_known_orders_and_resolves_uncertain_ones(self):
        executor = await _executor()
        executor._cancel_timed_out_order = AsyncMock(
            side_effect=lambda cid, metadata: metadata.__setitem__("cancel_requested", True),
        )
        executor._resolve_unknown_submission = AsyncMock()
        executor.trade_metadata["known"] = {"client_order_id": "known", "order_id": "ex-1"}
        executor.trade_metadata["uncertain"] = {"client_order_id": "uncertain", "submission_uncertain": True}

        assert await executor.cancel_resting_order("known") is True
        assert await executor.cancel_resting_order("known") is True  # already requested
        executor._cancel_timed_out_order.assert_awaited_once()
        assert await executor.cancel_resting_order("uncertain") is False
        executor._resolve_unknown_submission.assert_awaited_once()
        assert await executor.cancel_resting_order("missing") is False

    @pytest.mark.asyncio
    async def test_post_only_order_is_sent_once_and_a_4xx_is_a_definitive_rejection(self, client):  # noqa: F811
        class _Rejected(Exception):
            status = 400
            body = "post only order would cross"

        client.client.create_order_v2 = AsyncMock(side_effect=_Rejected())

        result = await client.create_order(
            **_order("exit", action="sell"), time_in_force="good_till_canceled",
            post_only=True, expiration_ts=int(time.time()) + 5,
        )

        assert result["not_submitted"] is True and result["rejected"] is True
        client.client.create_order_v2.assert_awaited_once()
        sent = client.client.create_order_v2.await_args.kwargs
        assert sent["post_only"] is True and sent["time_in_force"] == "good_till_canceled"

    @pytest.mark.asyncio
    async def test_post_only_network_error_stays_uncertain(self, client):  # noqa: F811
        client.client.create_order_v2 = AsyncMock(side_effect=ConnectionError("reset"))

        with pytest.raises(Exception):
            await client.create_order(
                **_order("exit", action="sell"), time_in_force="good_till_canceled",
                post_only=True, expiration_ts=int(time.time()) + 5,
            )
        client.client.create_order_v2.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_regular_orders_still_send_post_only_false(self, client):  # noqa: F811
        await client.create_order(**_order())
        assert client.client.create_order_v2.await_args.kwargs["post_only"] is False


def _monitor_with_pending(age_seconds, *, tracked):
    monitor, position, book, _ = setup("yes", "stop_loss", size=8, depth=100)
    monitor.executor.pending_client_order_ids = {"exit-old": (time.time(), 0)} if tracked else {}
    monitor.executor.trade_metadata = {}
    monitor.pending_exit_orders["TEST:yes"] = ("exit-old", time.time() - age_seconds)
    return monitor, position


class TestPendingExitRelease:
    """Orphaned pending exits are released; tracked ones keep blocking a second sell."""

    def test_stale_untracked_pending_exit_is_released(self):
        monitor, _ = _monitor_with_pending(60, tracked=False)
        assert monitor._release_orphaned_pending_exit("TEST:yes", monitor.pending_exit_orders["TEST:yes"])
        assert "TEST:yes" not in monitor.pending_exit_orders

    @pytest.mark.parametrize("age,tracked", [(60, True), (1, False)])
    def test_tracked_or_recent_pending_exit_is_kept(self, age, tracked):
        monitor, _ = _monitor_with_pending(age, tracked=tracked)
        pending = monitor.pending_exit_orders["TEST:yes"]
        assert not monitor._release_orphaned_pending_exit("TEST:yes", pending)
        assert monitor.pending_exit_orders["TEST:yes"] == pending

    def test_pending_exit_is_kept_when_tracking_cannot_be_inspected(self):
        monitor, _ = _monitor_with_pending(60, tracked=False)
        del monitor.executor.pending_client_order_ids, monitor.executor.trade_metadata
        assert not monitor._release_orphaned_pending_exit("TEST:yes", monitor.pending_exit_orders["TEST:yes"])

    def test_order_reserved_in_position_manager_is_still_tracked(self):
        monitor, _ = _monitor_with_pending(60, tracked=False)
        monitor.position_manager.pending_orders = {"exit-old": {"action": "sell"}}
        assert not monitor._release_orphaned_pending_exit("TEST:yes", monitor.pending_exit_orders["TEST:yes"])

    @pytest.mark.asyncio
    async def test_stop_loss_resumes_after_orphaned_pending_exit(self):
        monitor, _ = _monitor_with_pending(60, tracked=False)
        submitted = asyncio.Event()
        monitor.executor.execute_trade = AsyncMock(side_effect=lambda **_: submitted.set() or "exit-new")
        await monitor.start()
        try:
            await asyncio.wait_for(submitted.wait(), 1)
        finally:
            await monitor.stop()
        assert monitor.executor.execute_trade.await_args.kwargs["close_reason"] == "stop_loss"
        assert monitor.pending_exit_orders["TEST:yes"][0] == "exit-new"

    @pytest.mark.asyncio
    async def test_tracked_pending_exit_still_prevents_a_second_sell(self):
        monitor, _ = _monitor_with_pending(60, tracked=True)
        monitor.config.EXIT_MONITOR_INTERVAL = 0.01
        await monitor.start()
        try:
            await asyncio.sleep(0.1)
        finally:
            await monitor.stop()
        monitor.executor.execute_trade.assert_not_awaited()


class TestExitIsolation:
    """Exits have their own queue and one failing exit check does not stop the others."""

    @pytest.mark.asyncio
    async def test_exits_use_their_own_queue(self):
        executor = await _executor()
        await executor.position_manager.add_position("EXIT-MKT", "yes", 5, 40, 0.05)
        await executor.execute_trade(
            ticker="ENTRY-MKT", side="yes", action="buy", price=40, size=4,
            edge=.1, sizing_edge=.1, client_order_id="entry",
        )
        await executor.execute_trade(
            ticker="EXIT-MKT", side="yes", action="sell", price=38, size=5,
            edge=0.0, client_order_id="exit",
        )
        assert executor.order_queue.get_nowait()["client_order_id"] == "entry"
        assert executor.exit_queue.get_nowait()["client_order_id"] == "exit"
        assert executor.order_queue.empty() and executor.exit_queue.empty()

    @pytest.mark.asyncio
    async def test_exit_submits_while_entry_validation_is_still_running(self):
        executor = await _executor()
        executor.submissions_enabled = True
        entry_validating = asyncio.Event()
        release_entry = asyncio.Event()

        async def slow_validator(metadata):
            # Stands in for a REST verification that can take up to a second.
            entry_validating.set()
            await release_entry.wait()
            return None

        submitted = []

        async def create_order(**kwargs):
            submitted.append(kwargs["action"])
            return {"order": {"order_id": f"oid-{kwargs['client_order_id']}", "status": "resting"}}

        executor.entry_validator = slow_validator
        executor.kalshi_client.create_order = AsyncMock(side_effect=create_order)
        executor.ledger.record_order = AsyncMock()
        await executor.position_manager.add_position("EXIT-MKT", "yes", 5, 40, 0.05)

        executor.running = True
        workers = [
            asyncio.create_task(executor._order_worker_loop()),
            asyncio.create_task(executor._order_worker_loop(executor.exit_queue)),
        ]
        try:
            await executor.execute_trade(
                ticker="ENTRY-MKT", side="yes", action="buy", price=40, size=4,
                edge=.1, sizing_edge=.1, client_order_id="entry",
            )
            await asyncio.wait_for(entry_validating.wait(), 1)
            await executor.execute_trade(
                ticker="EXIT-MKT", side="yes", action="sell", price=38, size=5,
                edge=0.0, client_order_id="exit",
            )
            for _ in range(100):
                if submitted:
                    break
                await asyncio.sleep(0.01)
            # The stop-loss reached the exchange while the entry was still blocked.
            assert submitted == ["sell"]
        finally:
            release_entry.set()
            executor.running = False
            for worker in workers:
                worker.cancel()
            await asyncio.gather(*workers, return_exceptions=True)

    @pytest.mark.asyncio
    async def test_emergency_stop_drains_the_exit_queue(self):
        executor = await _executor()
        await executor.position_manager.add_position("EXIT-MKT", "yes", 5, 40, 0.05)
        await executor.execute_trade(
            ticker="EXIT-MKT", side="yes", action="sell", price=38, size=5,
            edge=0.0, client_order_id="exit",
        )
        assert not executor.exit_queue.empty()
        processed = []

        async def process(order_request):
            processed.append(order_request["client_order_id"])

        executor._process_order = process
        await executor.emergency_stop(timeout=1)
        assert processed == ["exit"]
        assert executor.exit_queue.empty()

    @pytest.mark.asyncio
    async def test_exit_check_failure_is_isolated_to_its_position(self):
        monitor, position, book, _ = setup("yes", "stop_loss", size=8, depth=100)
        broken = {**position, "ticker": "BROKEN"}
        monitor.register_position("BROKEN", "yes", 50, 65, "entry-broken")
        # The broken position is checked first, as a poisoned one would be.
        monitor.position_manager.get_all_positions = AsyncMock(return_value=[broken, position])
        original_check = monitor._check_exit_conditions

        async def check(pos):
            if pos["ticker"] == "BROKEN":
                raise KeyError("corrupt position state")
            return await original_check(pos)

        monitor._check_exit_conditions = check
        submitted = asyncio.Event()
        monitor.executor.execute_trade = AsyncMock(side_effect=lambda **_: submitted.set() or "exit-1")
        await monitor.start()
        try:
            await asyncio.wait_for(submitted.wait(), 1)
        finally:
            await monitor.stop()
        order = monitor.executor.execute_trade.await_args.kwargs
        assert (order["ticker"], order["close_reason"]) == ("TEST", "stop_loss")


# Urgent liquidation

@pytest.mark.asyncio
async def test_stop_stays_required_after_price_recovery():
    monitor, position, book, _ = setup(size=100, depth=30)
    first = await monitor._check_exit_conditions(position)
    assert first.reason == 'stop_loss' and first.exit_size == 30
    book.bid, book.ask = 51, 53
    recovered = await monitor._check_exit_conditions(position)
    assert recovered.should_exit and recovered.reason == 'stop_loss'
    assert position['urgent_exit']['remaining'] == 100  # submission is not a fill


@pytest.mark.asyncio
async def test_missing_bid_latches_stop_before_liquidity_returns():
    monitor, position, book, _ = setup()
    monitor.config.EMPTY_BID_STOP_GRACE_SECONDS = 2.0
    book.bid = None
    # A momentary quote pull is not yet a breach.
    assert not (await monitor._check_exit_conditions(position)).should_exit
    assert not position.get('urgent_exit')
    monitor._empty_bid_since['TEST:yes'] -= 2.5  # the bid side stayed empty
    condition = await monitor._check_exit_conditions(position)
    assert not condition.should_exit
    assert position['urgent_exit']['reason'] == 'stop_loss'
    status = monitor.urgent_exit_status(position)
    assert status['remaining'] == position['size'] and status['blocked_reason']
    book.bid, book.ask = 51, 53
    assert (await monitor._check_exit_conditions(position)).reason == 'stop_loss'


def snapshot_book(levels):
    return SimpleNamespace(get_orderbook_snapshot=lambda _: {'yes': levels, 'no': [
        {'type': 'bid', 'price': 49, 'size': 10000}]})


def test_sweep_uses_only_bids_on_held_contract_and_respects_price_floor():
    book = snapshot_book([
        {'type': 'bid', 'price': 47, 'size': 1000},
        {'type': 'ask', 'price': 49, 'size': 1000},
        {'type': 'bid', 'price': 50, 'size': 30},
        {'type': 'bid', 'price': 48, 'size': 70},
    ])
    assert bounded_bid_plan(book, 'TEST', 'yes', 50, 100, 2) == (48, 100)
    assert bounded_bid_plan(book, 'TEST', 'yes', 50, 100, 1) == (50, 30)
    assert bounded_bid_plan(book, 'TEST', 'yes', 50, 20, 2) == (50, 20)


@pytest.mark.asyncio
async def test_urgent_submission_sweeps_and_rechecks_changed_depth():
    monitor, position, book, _ = setup(size=100, depth=30)
    monitor.config.URGENT_EXIT_MAX_SLIPPAGE_CENTS = 2
    levels = [{'type': 'bid', 'price': 43, 'size': 30},
              {'type': 'bid', 'price': 41, 'size': 70}]
    book.get_orderbook_snapshot = lambda _: {'yes': levels}
    condition = await monitor._check_exit_conditions(position)
    assert (condition.exit_price, condition.exit_size) == (41, 100)
    levels[1]['size'] = 20
    await monitor._execute_exit(position, condition)
    order = monitor.executor.execute_trade.await_args.kwargs
    assert (order['price'], order['size']) == (41, 50)


async def open_manager(size=100):
    manager = PositionManager(1000, 1000, max_urgent_exit_exposure=20)
    await manager.add_position('TEST', 'yes', size, 50, .2)
    return manager


@pytest.mark.asyncio
async def test_confirmed_partial_fills_reduce_requirement_and_release_entry_blocks():
    manager = await open_manager()
    manager.require_urgent_exit('TEST', 'yes', 'stop_loss', 100)
    assert await manager.urgent_entry_block_reason('TEST') == 'urgent_exit_in_progress'
    assert await manager.urgent_entry_block_reason('OTHER') == 'urgent_exit_exposure_limit'
    assert await manager.reserve_pending_order(client_order_id='buy', ticker='TEST', side='yes',
        action='buy', size=1, price=50, edge=.2) == 0
    await manager.close_position('TEST', 43, 70, 'yes')
    position = await manager.get_position('TEST', 'yes')
    assert position['urgent_exit']['remaining'] == 30
    assert await manager.urgent_entry_block_reason('OTHER') is None  # $15 remains
    assert await manager.urgent_entry_block_reason('TEST') == 'urgent_exit_in_progress'
    await manager.close_position('TEST', 43, 30, 'yes')
    assert await manager.urgent_entry_block_reason('TEST') is None


@pytest.mark.asyncio
async def test_timeout_only_requires_expired_lots_and_does_not_exit_newer_lots():
    manager = await open_manager(10)
    manager.positions['TEST:yes']['lots'][0]['entry_time'] -= timedelta(seconds=120)
    manager.positions['TEST:yes']['entry_time'] -= timedelta(seconds=120)
    await manager.add_position('TEST', 'yes', 5, 50, .2)
    monitor, _, book, _ = setup(reason='timeout', size=15, depth=100)
    monitor.position_manager = manager
    position = await manager.get_position('TEST', 'yes')
    result = await monitor._check_exit_conditions(position)
    assert result.reason == 'timeout' and result.exit_size == 10
    await manager.close_position('TEST', 49, 10, 'yes')
    remaining = await manager.get_position('TEST', 'yes')
    assert remaining['size'] == 5 and remaining['urgent_exit'] is None
    assert (await monitor._check_exit_conditions(remaining)).reason != 'timeout'


@pytest.mark.asyncio
async def test_intent_and_partial_remainder_survive_real_sqlite_restart(tmp_path):
    url = f"sqlite+aiosqlite:///{(tmp_path / 'urgent.db').as_posix()}"
    ledger = TransactionalLedger(url)
    await ledger.initialize()
    try:
        manager = await open_manager()
        executor = make_executor(position_manager=manager, ledger=ledger)
        await executor.persist_exit_requirement('TEST', 'yes', 'stop_loss', 100)
        await manager.close_position('TEST', 43, 30, 'yes')
        await executor._persist_runtime_state([])
        await ledger.close()
        ledger = TransactionalLedger(url)
        await ledger.initialize()
        saved = await ledger.load_runtime_state()
        restarted = PositionManager(1000, 1000)
        await restarted.replace_positions(saved['positions'])
        position = await restarted.get_position('TEST', 'yes')
        assert position['urgent_exit']['remaining'] == 70
        monitor, _, book, _ = setup(size=70, depth=100)
        monitor.position_manager = restarted
        monitor.register_reconciled_position(position)
        book.bid, book.ask = 51, 53
        assert (await monitor._check_exit_conditions(position)).reason == 'stop_loss'
    finally:
        await ledger.close()


@pytest.mark.asyncio
async def test_failed_persistence_prevents_sell_and_retries_dirty_requirement():
    manager = await open_manager()
    executor = make_executor(position_manager=manager)
    executor.ledger.sync_runtime_state = AsyncMock(side_effect=[RuntimeError('disk'), None])
    executor.execute_trade = AsyncMock()
    monitor, _, _, _ = setup(size=100)
    monitor.position_manager, monitor.executor = manager, executor
    condition = await monitor._check_exit_conditions(await manager.get_position('TEST', 'yes'))
    assert condition.reason == 'exit_state_persistence_failed' and not condition.should_exit
    assert await manager.urgent_entry_block_reason('TEST')
    executor.execute_trade.assert_not_awaited()
    condition = await monitor._check_exit_conditions(await manager.get_position('TEST', 'yes'))
    assert condition.should_exit and condition.reason == 'stop_loss'
    assert executor.ledger.sync_runtime_state.await_count == 2


@pytest.mark.asyncio
async def test_confirmed_fill_commits_required_remainder_and_rollback_keeps_intent():
    from tests.storage.ledger_helpers import setup as fill_setup, fill_order
    executor, monitor, _ = await fill_setup()
    try:
        await fill_order(executor, monitor, 'entry', 'buy', 10)
        await executor.persist_exit_requirement('TEST', 'yes', 'stop_loss', 10)
        commit = executor.ledger.commit_fill
        executor.ledger.commit_fill = AsyncMock(side_effect=RuntimeError('disk'))
        with pytest.raises(RuntimeError):
            await fill_order(executor, monitor, 'failed-sell', 'sell', 3)
        position = await executor.position_manager.get_position('TEST', 'yes')
        assert position['size'] == position['urgent_exit']['remaining'] == 10
        executor.ledger.commit_fill = commit
        await fill_order(executor, monitor, 'sell', 'sell', 3)
        saved = await executor.ledger.load_runtime_state()
        assert saved['positions'][0]['size'] == saved['positions'][0]['urgent_exit']['remaining'] == 7
    finally:
        await executor.ledger.close()


@pytest.mark.asyncio
async def test_delayed_timeout_requirement_does_not_reliquidate_new_lots():
    manager = await open_manager(10)
    manager.positions['TEST:yes']['lots'][0]['entry_time'] -= timedelta(seconds=120)
    await manager.add_position('TEST', 'yes', 5, 50, .2)
    executor = make_executor(position_manager=manager)
    # The old lot closes before a monitor's stale timeout request gets the fill lock.
    await manager.close_position('TEST', 49, 10, 'yes')
    assert await executor.persist_exit_requirement('TEST', 'yes', 'timeout', 10, timeout_seconds=60) is None
    assert (await manager.get_position('TEST', 'yes'))['size'] == 5


@pytest.mark.asyncio
async def test_queued_entry_is_rejected_after_urgent_exit_appears():
    from tests.main.orchestration_helpers import _bot
    bot = _bot()
    manager = await open_manager()
    bot.position_manager = manager
    manager.require_urgent_exit('TEST', 'yes', 'stop_loss', 100)
    assert await bot._validate_queued_entry({'ticker': 'TEST', 'side': 'yes'}) == 'urgent_exit_in_progress'
    assert await bot._validate_queued_entry({'ticker': 'OTHER', 'side': 'yes'}) == 'urgent_exit_exposure_limit'


def test_entry_buffer_accounts_for_existing_holdings_and_pending_buys(monkeypatch):
    from tests.main.orchestration_helpers import _bot
    from tests.main.entry_sizing_helpers import _book
    from config import Config
    bot = _bot()
    monkeypatch.setattr(Config, 'MAX_ENTRY_TO_BID_DEPTH_RATIO', .5)
    bot.position_manager.positions = {'TEST:yes': {'ticker': 'TEST', 'side': 'yes', 'size': 40}}
    bot.position_manager.pending_orders = {'buy': {'client_order_id': 'buy', 'ticker': 'TEST',
        'side': 'yes', 'action': 'buy', 'size': 20}}
    _book(bot, ask_depth=200, bid_depth=200)
    assert bot._cap_size_to_liquidity('TEST', 'yes', 45, 100)[0] == 40
    assert bot._cap_size_to_liquidity('TEST', 'yes', 45, 100, exclude_client_order_id='buy')[0] == 60


@pytest.mark.asyncio
async def test_unresolved_exit_raises_alert_and_reports_global_entry_block():
    from tests.main.orchestration_helpers import _bot
    bot = _bot()
    manager = await open_manager()
    manager.require_urgent_exit('TEST', 'yes', 'stop_loss', 100)
    manager.positions['TEST:yes']['urgent_exit']['started_at'] = time.time() - 30
    monitor, _, _, _ = setup(size=100)
    bot.position_manager, bot.exit_monitor = manager, monitor
    monitor.position_manager = manager
    status = await bot._control_plane_status()
    assert {'urgent_exit_unresolved', 'urgent_exit_exposure_limit'} <= {a['code'] for a in status['alerts']}
    assert 'urgent_exit_exposure_limit' in status['not_ready_reasons']
    assert status['risk']['urgent_exit_exposure_dollars'] == 50
    assert status['position_controls']['TEST:yes']['urgent_exit_status']['remaining'] == 100


@pytest.mark.parametrize('name,value', [
    ('URGENT_EXIT_MAX_SLIPPAGE_CENTS', -1), ('URGENT_EXIT_MAX_SLIPPAGE_CENTS', float('nan')),
    ('MAX_URGENT_EXIT_EXPOSURE', 0), ('MAX_URGENT_EXIT_EXPOSURE', float('inf')),
    ('URGENT_EXIT_ALERT_SECONDS', 0), ('URGENT_EXIT_ALERT_SECONDS', float('nan')),
])
def test_invalid_liquidation_config_is_rejected(name, value):
    from config import Config
    errors = type('InvalidConfig', (Config,), {name: value}).validate()
    assert any(name in error for error in errors)
