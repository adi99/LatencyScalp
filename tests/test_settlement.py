"""Positions that reach their market's settlement are booked at the payout, once."""

import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
import pytest_asyncio

import main
from src.storage.ledger import TransactionalLedger
from src.strategy.executor import TradeExecutor
from src.strategy.position_manager import PositionManager
from src.strategy.settlement import KalshiSettlements, SettlementMonitor, SettlementStatus
from tests.main.orchestration_helpers import _bot


def kalshi_client():
    as_of = {"as_of_time": (datetime.now(timezone.utc) + timedelta(seconds=5)).isoformat()}
    return SimpleNamespace(
        get_user_data_timestamp=AsyncMock(return_value=as_of),
        get_positions=AsyncMock(return_value={"positions": []}),
        get_orders=AsyncMock(return_value={"orders": []}),
        get_fills=AsyncMock(return_value={"fills": []}),
        get_balance=AsyncMock(return_value={"balance": 10_000, "portfolio_value": 0}),
        get_queue_positions=AsyncMock(return_value={"queue_positions": []}),
        cancel_all_resting_orders=AsyncMock(return_value={"cancelled": [], "failed": []}),
        block_new_entries=Mock(), on_fill=Mock(), on_order_update=Mock(), on_api_error=Mock(),
    )


async def until(predicate, timeout=3.0):
    deadline = asyncio.get_running_loop().time() + timeout
    while not predicate():
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError("condition not reached")
        await asyncio.sleep(0.01)


@pytest_asyncio.fixture
async def stack(tmp_path):
    ledger = TransactionalLedger("sqlite+aiosqlite:///:memory:")
    await ledger.initialize()
    manager = PositionManager(1000, 300)
    executor = TradeExecutor(kalshi_client(), manager, ledger, submissions_enabled=True,
                             metrics_file=str(tmp_path / "metrics.json"))
    executor.reconciliation_lag_timeout_seconds = 0
    await executor.start()
    yield SimpleNamespace(executor=executor, manager=manager)
    await executor.stop()
    await ledger.close()


@pytest.mark.asyncio
async def test_no_contracts_settle_at_the_complement_and_bad_payouts_are_refused(stack):  # noqa: F811
    await stack.manager.add_position(ticker="KX-1", side="no", size=4, price=30, edge=0.1)
    assert await stack.executor.book_settlement("KX-1", "no", 0, source="kalshi finalized result=no") == 4
    assert await stack.manager.get_position("KX-1", "no") is None
    assert stack.manager.daily_pnl == pytest.approx((100 - 30) * 4 / 100, abs=0.01)
    with pytest.raises(ValueError):
        await stack.executor.book_settlement("KX-1", "maybe", 100, source="x")
    with pytest.raises(ValueError):
        await stack.executor.book_settlement("KX-1", "yes", 101, source="x")


# --- venue resolvers ------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("market,expected", [
    ({"status": "active"}, SettlementStatus(False, None, "kalshi active")),
    ({}, SettlementStatus(False, None, "kalshi unknown")),
    ({"status": "determined", "settlement_value_dollars": "1.0000"}, SettlementStatus(True, None, "kalshi determined")),
    ({"status": "disputed"}, SettlementStatus(True, None, "kalshi disputed")),
    ({"status": "finalized", "result": "yes", "settlement_value_dollars": "1.0000"},
     SettlementStatus(True, 100.0, "kalshi finalized result=yes")),
    ({"status": "finalized", "result": "no", "settlement_value_dollars": "0"},
     SettlementStatus(True, 0.0, "kalshi finalized result=no")),
    ({"status": "finalized", "result": "scalar", "settlement_value_dollars": "0.5000"},
     SettlementStatus(True, 50.0, "kalshi finalized result=scalar")),
    ({"status": "finalized", "settlement_value_dollars": None}, SettlementStatus(True, None, "kalshi finalized")),
    ({"status": "finalized", "settlement_value_dollars": "7"}, SettlementStatus(True, None, "kalshi finalized")),
    ({"status": "finalized", "settlement_value_dollars": "n/a"}, SettlementStatus(True, None, "kalshi finalized")),
])
async def test_kalshi_pays_only_once_finalized(market, expected):
    client = SimpleNamespace(get_market=AsyncMock(return_value=market))
    assert await KalshiSettlements(client).status("KX-1") == expected
    client.get_market.assert_awaited_once_with("KX-1", use_cache=False)


class Index:
    def __init__(self, metadata=None):
        self.metadata = metadata or {}

    def get_market_metadata(self, ticker):
        return self.metadata.get(ticker)


# --- the monitor ----------------------------------------------------------------------

def _monitor(statuses, positions=(), **kwargs):
    resolver = SimpleNamespace(status=AsyncMock(side_effect=lambda ticker: statuses[ticker]))
    executor = SimpleNamespace(book_settlement=AsyncMock(return_value=3), processed_fill_ids=set())
    manager = SimpleNamespace(get_all_positions=AsyncMock(return_value=list(positions)))
    now = [0.0]
    monitor = SettlementMonitor(executor, manager, kalshi=resolver,
                                clock=lambda: now[0], **kwargs)
    return monitor, resolver, executor, now


@pytest.mark.asyncio
async def test_status_is_cached_briefly_and_probes_report_settling():
    monitor, resolver, _, now = _monitor({"KX-1": SettlementStatus(True), "KX-2": SettlementStatus(False),
                                          "KX-3": SettlementStatus(False, 100.0)})
    assert await monitor.is_settling("KX-1") and not await monitor.is_settling("KX-2")
    assert await monitor.is_settling("KX-3")  # final payout known
    await monitor.is_settling("KX-1")
    assert resolver.status.await_count == 3
    now[0] += 16
    await monitor.is_settling("KX-1")
    assert resolver.status.await_count == 4
    no_venue = SettlementMonitor(SimpleNamespace(), SimpleNamespace())
    assert await no_venue.status("KX-1") == SettlementStatus(False, None, "no settlement resolver")


@pytest.mark.asyncio
async def test_sweep_books_final_payouts_and_survives_failures():
    statuses = {"KX-1": SettlementStatus(True, 100.0, "kalshi finalized result=yes"),
                "KX-2": SettlementStatus(True), "KX-3": SettlementStatus(True, 0.0, "x")}
    positions = [{"ticker": "KX-1", "side": "yes", "size": 3}, {"ticker": "KX-2", "side": "yes", "size": 1},
                 {"ticker": "KX-3", "side": "yes", "size": 2}, {"ticker": "KX-4", "side": "yes", "size": 0}]
    monitor, _, executor, _ = _monitor(statuses, positions)
    executor.book_settlement = AsyncMock(side_effect=[3, RuntimeError("ledger busy")])
    assert await monitor.sweep_once() == 1 and monitor.booked == 1
    executor.book_settlement.assert_any_await("KX-1", "yes", 100.0, source="kalshi finalized result=yes",
                                              exit_monitor=None)


@pytest.mark.asyncio
async def test_lifecycle_events_wake_the_sweep_and_the_loop_stops_cleanly():
    monitor, resolver, executor, _ = _monitor({"KX-1": SettlementStatus(True, 100.0, "x")},
                                              [{"ticker": "KX-1", "side": "yes", "size": 3}],
                                              interval_seconds=3600)
    monitor._cache["KX-1"] = (0.0, SettlementStatus(False))
    monitor.on_market_update({"msg": {"market_ticker": "KX-1", "event_type": "active"}})  # not a settlement
    assert "KX-1" in monitor._cache and not monitor._wake.is_set()
    monitor.on_market_update({"type": "market_lifecycle", "msg": {"market_ticker": "KX-1", "event_type": "determined"}})
    assert "KX-1" not in monitor._cache and monitor._wake.is_set()
    monitor.start()
    monitor.start()  # idempotent
    await until(lambda: executor.book_settlement.await_count)
    monitor.sweep_once = AsyncMock(side_effect=RuntimeError("boom"))
    monitor.on_market_update({"ticker": "KX-1", "type": "finalized"})
    await asyncio.sleep(0.05)  # a failing sweep is logged; the loop keeps running
    assert monitor._task is not None and not monitor._task.done()
    await monitor.stop()
    await monitor.stop()
    assert monitor._task is None


@pytest.mark.asyncio
async def test_the_loop_also_sweeps_on_its_interval():
    monitor, _, executor, _ = _monitor({"KX-1": SettlementStatus(True, 0.0, "x")},
                                       [{"ticker": "KX-1", "side": "yes", "size": 1}], interval_seconds=0.01)
    monitor.start()
    await until(lambda: executor.book_settlement.await_count)
    await monitor.stop()


@pytest.mark.asyncio
async def test_reconciliation_probe_failures_are_not_settlement():
    from src.strategy.executor_reconciliation import ReconciliationMixin

    holder = SimpleNamespace(settlement_probe=None)  # no settlement monitor wired in
    assert await ReconciliationMixin._market_settling(holder, "KX-1") is False
    holder.settlement_probe = AsyncMock(side_effect=RuntimeError("down"))
    assert await ReconciliationMixin._market_settling(holder, "KX-1") is False
    holder.settlement_probe = AsyncMock(return_value=True)
    assert await ReconciliationMixin._market_settling(holder, "KX-1") is True


# --- engine wiring ----------------------------------------------------------------------

def test_engine_wires_the_monitor_into_reconciliation_and_kalshi_lifecycle(monkeypatch):
    from tests.main.orchestration_helpers import _init

    bot, instances = _init(monkeypatch)
    monitor = bot.settlement_monitor
    assert bot.executor.settlement_probe == monitor.is_settling
    instances["KalshiAsyncClient"].on_market_update.assert_any_call(monitor.on_market_update)
    assert isinstance(monitor.kalshi, KalshiSettlements)
    assert monitor.exit_monitor is bot.exit_monitor


@pytest.mark.asyncio
async def test_run_starts_and_shutdown_stops_the_monitor(monkeypatch):
    bot = _bot()
    bot.settlement_monitor = SimpleNamespace(start=Mock(), stop=AsyncMock())
    bot.load_kalshi_markets = AsyncMock()
    for name in ("_cache_cleanup_loop", "_stats_logging_loop", "_kill_switch_loop",
                 "_restore_exit_monitor_state"):
        setattr(bot, name, AsyncMock())
    monkeypatch.setattr(main.Config, "INSTANCE_ROLE", "writer")
    await bot.run()
    await asyncio.sleep(0)
    bot.settlement_monitor.start.assert_called_once()
    bot.settlement_monitor.stop.assert_awaited_once()
