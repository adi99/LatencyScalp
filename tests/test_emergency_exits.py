"""Offline emergency-exit liquidity and pending-order safety regressions."""

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from src.strategy.exit_monitor import PositionExitMonitor
from src.utils.orderbook_guard import OrderbookGuard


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


@pytest.mark.asyncio
@pytest.mark.parametrize("side", ["yes"])
@pytest.mark.parametrize("reason", ["stop_loss", "timeout"])
@pytest.mark.parametrize("size,depth,expected", [(2, 2, 2), (8, 2, 2), (8, 100, 8)])
@pytest.mark.parametrize("constraint", ["depth", "wide_spread", "closing_soon"])
async def test_emergency_ignores_entry_filters_and_sells_only_bid_liquidity(side, reason, size, depth, expected, constraint):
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
async def test_minimum_hold_never_delays_emergency(side, reason):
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
async def test_unknown_bid_liquidity_defers_and_retains_monitoring(side, reason, depth):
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
async def test_less_than_minimum_contract_bid_depth_defers(side, depth):
    monitor, position, _, _ = setup(side, depth=depth)
    condition = await monitor._check_exit_conditions(position)
    assert not condition.should_exit
    assert condition.reason == "exit_liquidity_empty"
    assert f"TEST:{side}" in monitor.position_targets


@pytest.mark.asyncio
async def test_missing_depth_api_defers_without_assuming_full_liquidity():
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
async def test_missing_or_unstructured_quote_never_forces_an_exit(side, age, bid, ask):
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
async def test_existing_stale_structured_policy_keeps_emergency_partial_exits(side, reason, age):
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
async def test_ordinary_profit_taking_keeps_filters_and_full_position_size(side, failure, profit_reason):
    monitor, position, book, index = setup(side, depth=100)
    position["entry_time"] = datetime.now(timezone.utc) - timedelta(seconds=20)
    book.bid, book.ask = 65, 67
    if profit_reason == "break_even":
        monitor.position_targets[f"TEST:{side}"]["target_price"] = 80
    # Convergence now requires a fresh fair value, not only a cached target.
    monitor.set_fair_value_provider(AsyncMock(return_value=.80 if profit_reason == 'break_even' else .65))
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
async def test_emergency_rechecks_depth_before_submission(side, new_depth, expected):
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
async def test_partial_liquidation_resumes_after_accounting_releases_pending(side):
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
async def test_quote_becoming_unstructured_before_submission_defers(change):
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
async def test_unavailable_snapshot_with_stale_in_exception_is_not_stale_fallback():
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
async def test_monitor_never_expires_pending_exit_by_age(monkeypatch, side, pending):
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
async def test_failed_submission_keeps_monitoring_without_pending_exit(failure):
    monitor, position, _, _ = setup()
    monitor.executor.execute_trade = AsyncMock(return_value=None, side_effect=failure)
    await monitor._execute_exit(position, await monitor._check_exit_conditions(position))
    assert monitor.pending_exit_orders == {}
    assert "TEST:yes" in monitor.position_targets
    assert monitor.exits_executed == 0


@pytest.mark.parametrize("side", ["yes"])
@pytest.mark.parametrize("target", [None, 65.875])
def test_reconciled_position_preserves_fractional_basis_and_target(side, target):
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
async def test_fractional_reconciled_target_is_not_rounded_into_convergence(side):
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
async def test_timeout_missing_fresh_book_reports_liquidity_and_keeps_pending(side, missing):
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
async def test_fresh_bid_only_book_can_liquidate_emergency(side, reason, depth):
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
async def test_stale_bid_only_book_does_not_relax_existing_structure_policy(side, age):
    monitor, position, book, _ = setup(side, "timeout")
    book.age, book.ask = age, None
    condition = await monitor._check_exit_conditions(position)
    assert not condition.should_exit
    assert condition.reason == "exit_liquidity_unavailable"
    assert book.depth_calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize("side", ["yes"])
async def test_bid_only_book_does_not_enable_ordinary_profit_taking(side):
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
async def test_monitor_warns_when_urgent_exit_is_deferred(monkeypatch, caplog, side, reason, missing):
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
