"""TradeExecutor runtime state, shutdown and bankroll."""

from types import SimpleNamespace
from unittest.mock import AsyncMock
import asyncio
import logging

import pytest

from src.strategy.executor import _TaskReentrantLock, TradeExecutor
from src.strategy.position_manager import PositionManager
from tests.factories import make_executor
from tests.ledger_stub import LedgerStub
from tests.storage.ledger_helpers import (
    _assert_released,
    _buy,
    _decisions,
    _executor_unsent_order_cleanup as _blocked_market_executor,
)
from tests.strategy.executor.reconciliation_helpers import (
    _executor_continuous_reconciliation as _executor_account_bankroll,
    _executor,
    _fill,
)
from tests.strategy.executor.state_and_shutdown_helpers import _bare_executor


class _GatedLedger(LedgerStub):
    """Records each write when its transaction completes, optionally held open."""

    def __init__(self):
        super().__init__()
        self.writes = []
        self.sync_gate = None
        self.commit_gate = None
        self.commit_started = asyncio.Event()
        self.sync_started = asyncio.Event()

    @staticmethod
    def _position_sizes(runtime_state):
        return {
            f"{position['ticker']}:{position['side']}": position['size']
            for position in runtime_state.get('positions', [])
        }

    async def sync_runtime_state(self, runtime_state, order_rows=()):
        self.sync_started.set()
        if self.sync_gate is not None:
            await self.sync_gate.wait()
        self.writes.append(('sync', self._position_sizes(runtime_state)))

    async def commit_fill(self, **kwargs):
        self.commit_started.set()
        if self.commit_gate is not None:
            await self.commit_gate.wait()
        committed = await super().commit_fill(**kwargs)
        self.writes.append(('fill', self._position_sizes(kwargs['runtime_state'])))
        return committed


async def _settle():
    for _ in range(10):
        await asyncio.sleep(0)


class TestRuntimeStateWriteOrdering:
    """Non-fill runtime-state writes must never overwrite or pre-empt a fill commit."""

    @pytest.mark.asyncio
    async def test_slow_state_sync_cannot_overwrite_a_later_fill_commit(self):
        e, _monitor, metadata = await _executor()
        ledger = e.ledger = _GatedLedger()
        ledger.sync_gate = asyncio.Event()

        # A reservation/cleanup write starts first and its transaction is slow.
        sync_task = asyncio.create_task(e._persist_runtime_state([]))
        await ledger.sync_started.wait()

        # A fill arrives while that write is still in flight.
        fill_task = asyncio.create_task(e.handle_fill_update(_fill(metadata, size=5)))
        await _settle()
        ledger.sync_gate.set()
        await asyncio.wait_for(asyncio.gather(sync_task, fill_task), timeout=5)

        # The durable tables are rewritten wholesale, so the last write wins and
        # must be the one that includes the fill.
        assert [kind for kind, _ in ledger.writes] == ['sync', 'fill']
        assert ledger.writes[-1][1] == {'TEST:yes': 5}
        assert e.position_manager.positions['TEST:yes']['size'] == 5

    @pytest.mark.asyncio
    async def test_state_sync_waits_for_in_flight_fill_instead_of_persisting_it_early(self):
        e, _monitor, metadata = await _executor()
        ledger = e.ledger = _GatedLedger()
        ledger.commit_gate = asyncio.Event()

        fill_task = asyncio.create_task(e.handle_fill_update(_fill(metadata, size=5)))
        await ledger.commit_started.wait()

        # The fill is applied in memory but not yet committed. Persisting that
        # snapshot now would record its effect without the fill row, and a
        # restart would replay the fill on top of it.
        sync_task = asyncio.create_task(e._persist_runtime_state([]))
        await _settle()
        assert ledger.writes == []
        assert not sync_task.done()

        ledger.commit_gate.set()
        await asyncio.wait_for(asyncio.gather(fill_task, sync_task), timeout=5)
        assert ledger.writes == [('fill', {'TEST:yes': 5}), ('sync', {'TEST:yes': 5})]

    @pytest.mark.asyncio
    async def test_failed_fill_commit_is_never_persisted_by_a_waiting_sync(self):
        e, _monitor, metadata = await _executor()
        ledger = e.ledger = _GatedLedger()
        ledger.commit_gate = asyncio.Event()

        async def failing_commit(**kwargs):
            ledger.commit_started.set()
            await ledger.commit_gate.wait()
            raise RuntimeError('database unavailable')

        ledger.commit_fill = failing_commit
        fill_task = asyncio.create_task(e.handle_fill_update(_fill(metadata, size=5)))
        await ledger.commit_started.wait()
        sync_task = asyncio.create_task(e._persist_runtime_state([]))
        await _settle()

        ledger.commit_gate.set()
        await asyncio.wait_for(asyncio.gather(fill_task, sync_task, return_exceptions=True), timeout=5)
        # The fill was rolled back in memory; the waiting sync must not resurrect it.
        assert ledger.writes == [('sync', {})]
        assert 'TEST:yes' not in e.position_manager.positions

    @pytest.mark.asyncio
    async def test_fill_lock_is_reentrant_for_owner_and_exclusive_for_other_tasks(self):
        lock = _TaskReentrantLock()
        order = []

        async def other():
            async with lock:
                order.append('other')

        async with lock:
            async with lock:  # Terminal cleanup persists state inside a fill.
                order.append('nested')
            task = asyncio.create_task(other())
            await _settle()
            assert order == ['nested']
            assert lock.locked()
        await asyncio.wait_for(task, timeout=5)
        assert order == ['nested', 'other']
        assert not lock.locked()

    @pytest.mark.asyncio
    async def test_fill_lock_releases_after_exception(self):
        lock = _TaskReentrantLock()
        with pytest.raises(ValueError):
            async with lock:
                async with lock:
                    raise ValueError('boom')
        assert not lock.locked()
        await asyncio.wait_for(lock.__aenter__(), timeout=1)
        await lock.__aexit__(None, None, None)


async def _sleeping_cleanup():
    try:
        await asyncio.sleep(60)
    except asyncio.CancelledError:
        raise


class TestExecutorShutdown:
    @pytest.mark.asyncio
    async def test_shutdown_drains_queued_exit_before_stopping_worker(self):
        executor = _bare_executor()
        processed = []

        async def _process_order(order_request):
            processed.append(order_request["client_order_id"])

        executor._process_order = _process_order
        executor.order_worker_task = asyncio.create_task(executor._order_worker_loop())
        await executor.order_queue.put({"client_order_id": "order-1", "action": "sell"})

        await asyncio.wait_for(executor.emergency_stop(), timeout=1.0)

        assert processed == ["order-1"]
        assert executor.order_queue.empty()
        assert not executor.running

    @pytest.mark.asyncio
    async def test_shutdown_does_not_hang_after_worker_processing_error(self):
        executor = _bare_executor()
        processed = []

        async def _process_order(order_request):
            processed.append(order_request["client_order_id"])
            raise RuntimeError("order failed")

        executor._process_order = _process_order
        executor.order_worker_task = asyncio.create_task(executor._order_worker_loop())
        await executor.order_queue.put({"client_order_id": "order-1", "action": "sell"})

        await asyncio.wait_for(executor.emergency_stop(), timeout=1.0)

        assert processed == ["order-1"]
        assert executor.order_queue.empty()
        assert not executor.running

    @pytest.mark.asyncio
    async def test_position_statistics_does_not_reenter_exposure_lock(self):
        manager = PositionManager(
            max_total_exposure=1000,
            max_correlated_exposure=1000,
        )
        await manager.add_position(
            ticker="TEST-MARKET",
            side="yes",
            size=10,
            price=50,
            edge=0.05,
        )
        await manager.record_trade(
            ticker="TEST-MARKET",
            side="yes",
            action="buy",
            size=10,
            price=50,
            edge=0.05,
        )

        stats = await asyncio.wait_for(manager.get_statistics(), timeout=1.0)

        assert stats["total_exposure"] == 5

    @pytest.mark.asyncio
    async def test_stop_cancels_cleanup_task(self):
        executor = _bare_executor()
        executor.order_worker_task = None
        executor.cleanup_task = asyncio.create_task(_sleeping_cleanup())

        await executor.stop()

        assert executor.cleanup_task.cancelled()
        assert not executor.running


TICKER = "KXNBA-26SEP28-LALBOS-LAL"


# --- Executor._update_bankroll ------------------------------------------------

def _bare_executor_account_bankroll(*, submissions_enabled):
    executor = make_executor()
    executor.position_manager = PositionManager(1000, 1000)
    executor.submissions_enabled = submissions_enabled
    return executor


# --- per-venue cash cap -------------------------------------------------------


def _per_contract(price, fee=.07):
    p = price / 100
    return p + fee * p * (1 - p)  # the order plus its entry fee


class TestAccountBankroll:
    """The sizing bankroll is the trading accounts' equity, read from the exchanges."""

    # --- PositionManager.set_bankroll -------------------------------------------

    @pytest.mark.asyncio
    async def test_set_bankroll_moves_sizing_and_the_exposure_cap(self):
        pm = PositionManager(1000, 1000)
        before = await pm.calculate_position_size(TICKER, .07, 52)
        pm.set_bankroll(100.0)
        assert (pm.bankroll, pm.max_total_exposure) == (100.0, 100.0)
        # Quarter Kelly: 0.25 x 0.07 / 0.48 of $100 = $3.65 -> 7 contracts at 52c.
        assert await pm.calculate_position_size(TICKER, .07, 52) == 7 < before
        pm.set_bankroll(0)
        assert await pm.calculate_position_size(TICKER, .07, 52) == 0

    @pytest.mark.parametrize("value", [float("nan"), float("inf"), None, True, "100"])
    def test_set_bankroll_rejects_unusable_values(self, value):
        pm = PositionManager(1000, 1000)
        with pytest.raises(ValueError):
            pm.set_bankroll(value)
        assert pm.bankroll == 1000

    def test_negative_bankroll_is_treated_as_empty(self):
        pm = PositionManager(1000, 1000)
        pm.set_bankroll(-5)
        assert (pm.bankroll, pm.max_total_exposure) == (0.0, 0.0)

    def test_only_material_bankroll_changes_are_logged_at_info(self, caplog):
        pm = PositionManager(1000, 1000)
        with caplog.at_level(logging.DEBUG, logger="src.strategy.position_manager"):
            pm.set_bankroll(100.0)   # first value: info
            pm.set_bankroll(101.0)   # 1% mark move: debug
            pm.set_bankroll(80.0)    # -21%: info
        levels = [r.levelno for r in caplog.records if "Bankroll set" in r.getMessage()]
        assert levels == [logging.INFO, logging.DEBUG, logging.INFO]

    @pytest.mark.parametrize("submissions_enabled", [True, False])
    def test_cash_sizes_entries_and_holdings_only_affect_the_exposure_ceiling(self, submissions_enabled):
        executor = _bare_executor_account_bankroll(submissions_enabled=submissions_enabled)
        # Cents, as Kalshi and the venue router report them: $80 cash + $25 positions.
        assert executor._update_bankroll({"balance": 8000, "portfolio_value": 2500}) == 80.0
        assert executor.position_manager.bankroll == 80.0
        assert executor.position_manager.max_total_exposure == 105.0

    def test_empty_account_stops_entries_when_orders_are_sent(self):
        executor = _bare_executor_account_bankroll(submissions_enabled=True)
        assert executor._update_bankroll({"balance": 0, "portfolio_value": 10000}) == 0.0
        assert executor.position_manager.bankroll == 0.0

    def test_empty_account_keeps_the_paper_bankroll_in_shadow(self):
        executor = _bare_executor_account_bankroll(submissions_enabled=False)
        assert executor._update_bankroll({"balance": 0, "portfolio_value": 0}) is None
        assert executor.position_manager.bankroll == 1000

    @pytest.mark.parametrize("balance", [
        None, [], {}, {"balance": 100}, {"balance": "x", "portfolio_value": 0},
        {"balance": float("nan"), "portfolio_value": 0}, {"balance": -100, "portfolio_value": 0},
        {"balance": None, "portfolio_value": 0},
    ])
    def test_unreadable_balances_change_nothing(self, balance):
        executor = _bare_executor_account_bankroll(submissions_enabled=True)
        assert executor._update_bankroll(balance) is None
        assert executor.position_manager.bankroll == 1000

    def test_position_manager_without_bankroll_support_is_left_alone(self):
        executor = _bare_executor_account_bankroll(submissions_enabled=True)
        executor.position_manager = SimpleNamespace()
        assert executor._update_bankroll({"balance": 100, "portfolio_value": 0}) is None

    # --- reconciliation applies it ----------------------------------------------

    @pytest.mark.asyncio
    async def test_startup_reconciliation_sets_the_bankroll_from_the_account(self):
        executor = await _executor_account_bankroll(balance={"balance": 10_000, "portfolio_value": 0})
        await executor.reconcile_state()
        assert executor.position_manager.bankroll == 100.0
        assert executor.position_manager.max_total_exposure == 100.0
        assert await executor.position_manager.calculate_position_size(TICKER, .07, 52) == 7

    @pytest.mark.asyncio
    async def test_each_reconciliation_follows_deposits_and_losses(self):
        executor = await _executor_account_bankroll(balance={"balance": 10_000, "portfolio_value": 0})
        await executor.run_continuous_reconciliation_once()
        assert executor.position_manager.bankroll == 100.0

        executor.kalshi_client.get_balance.return_value = {"balance": 25_000, "portfolio_value": 0}
        await executor.run_continuous_reconciliation_once()
        assert executor.position_manager.bankroll == 250.0

    @pytest.mark.asyncio
    async def test_no_order_spends_more_than_the_account_holds(self):
        pm = PositionManager(1000, 1000, fixed_entry_cash_fraction=1.0)
        pm.set_venue_cash({"kalshi": 10.0})
        assert await pm.calculate_position_size(TICKER, .07, 52) == int(10 / _per_contract(52)) == 18
        pm.set_venue_cash({"kalshi": 0.0})
        assert await pm.calculate_position_size(TICKER, .07, 52) == 0

    @pytest.mark.asyncio
    async def test_without_a_balance_read_there_is_no_cash_cap(self):
        assert await PositionManager(1000, 1000).calculate_position_size(TICKER, .07, 52) == 70

    @pytest.mark.asyncio
    async def test_spending_since_the_read_comes_off_the_cash(self):
        pm = PositionManager(1000, 1000, fixed_entry_cash_fraction=1.0)
        pm.set_venue_cash({"kalshi": 10.0})
        await pm.add_position("KXNFL-26SEP28-KCBUF-KC", "yes", 10, 50, .1)   # $5 filled on Kalshi
        await pm.reserve_pending_order(client_order_id="k2", ticker="KXNHL-26SEP28-BOSNYR-BOS", side="yes",
                                       action="buy", size=4, price=50, edge=.07)  # $2 pending on Kalshi
        assert await pm.calculate_position_size(TICKER, .07, 52) == int(3 / _per_contract(52)) == 5

    @pytest.mark.asyncio
    async def test_positions_held_at_the_read_are_not_counted_twice(self):
        pm = PositionManager(1000, 1000, fixed_entry_cash_fraction=1.0)
        await pm.add_position("KXNFL-26SEP28-KCBUF-KC", "yes", 10, 50, .1)
        pm.set_venue_cash({"kalshi": 10.0})       # cash already excludes that position
        assert await pm.calculate_position_size(TICKER, .07, 52) == 18

    @pytest.mark.asyncio
    @pytest.mark.parametrize("exit_price", [40, 60])
    async def test_cash_uses_actual_partial_exit_proceeds_and_all_fees(self, exit_price):
        ticker, venue = TICKER, "kalshi"
        pm = PositionManager(1000, 1000, fixed_entry_cash_fraction=1.0)
        pm.set_venue_cash({"kalshi": 10.0})
        await pm.add_position(ticker, "yes", 10, 50, .1, entry_fee=.18)
        await pm.deduct_fees_from_daily_pnl(.18, ticker=ticker)
        assert pm._venue_cash_available_unlocked(venue) == pytest.approx(4.82)
        await pm.close_position(ticker, exit_price, size=4, side="yes")
        await pm.deduct_fees_from_daily_pnl(.07, ticker=ticker)
        expected = 10 - 5 - .18 + 4 * exit_price / 100 - .07
        assert pm._venue_cash_available_unlocked(venue) == pytest.approx(expected)
        # A refresh includes earlier fills; subsequent fills must not double-count them.
        pm.set_venue_cash({venue: expected})
        await pm.close_position(ticker, exit_price, side="yes")
        await pm.deduct_fees_from_daily_pnl(.11, ticker=ticker)
        expected += 6 * exit_price / 100 - .11
        assert pm._venue_cash_available_unlocked(venue) == pytest.approx(expected)
        assert await pm.calculate_position_size(ticker, .07, 52) == int(expected / _per_contract(52))

    @pytest.mark.asyncio
    async def test_balance_refresh_keeps_unsent_buy_cash_reserved(self):
        pm = PositionManager(1000, 1000, fixed_entry_cash_fraction=1.0)
        pm.set_venue_cash({"kalshi": 10.0})
        await pm.reserve_pending_order(client_order_id="queued", ticker=TICKER, side="yes",
                                       action="buy", size=10, price=50, edge=.1)
        pm.set_venue_cash({"kalshi": 10.0})
        assert pm._venue_cash_available_unlocked("kalshi") == pytest.approx(4.825)
        await pm.add_position(TICKER, "yes", 4, 49, .1)
        await pm.release_pending_order("queued", filled_size=4)
        assert pm._venue_cash_available_unlocked("kalshi") == pytest.approx(4.935)
        await pm.release_pending_order("queued")
        assert pm._venue_cash_available_unlocked("kalshi") == pytest.approx(8.04)

    @pytest.mark.asyncio
    async def test_reservations_respect_the_account_cash(self):
        pm = PositionManager(1000, 1000, fixed_entry_cash_fraction=1.0)
        pm.set_venue_cash({"kalshi": 5.0})
        approved = await pm.reserve_pending_order(client_order_id="p1", ticker=TICKER, side="yes",
                                                  action="buy", size=100, price=52, edge=.07)
        assert approved == int(5 / _per_contract(52)) == 9

    @pytest.mark.parametrize("cash", [float("nan"), None, True, "5"])
    def test_unusable_venue_cash_is_rejected(self, cash):
        with pytest.raises(ValueError):
            PositionManager(1000, 1000).set_venue_cash({"kalshi": cash})

    @pytest.mark.parametrize("balance,expected", [
        ({"balance": 2500, "portfolio_value": 700}, {"kalshi": 25.0}),
        ({"portfolio_value": 0}, None),
        ({"balance": -1, "portfolio_value": 0}, None),
        ({"balance": "x", "portfolio_value": 0}, None),
        ({"balance": None, "portfolio_value": 0}, None),
    ])
    def test_cash_is_read_from_the_balance(self, balance, expected):
        assert TradeExecutor._venue_cash_dollars(balance) == expected


# Market entry blocks

@pytest.mark.asyncio
async def test_blocked_market_rejects_buys_but_other_markets_trade():
    executor = await _blocked_market_executor()
    executor.block_market("SETTLED-GAME", "market_settled")
    executor.block_market("SETTLED-GAME", "market_settled")

    assert await _buy(executor, "blocked", ticker="SETTLED-GAME") is None
    _assert_released(executor, "blocked")
    decision = (await _decisions(executor))["blocked:market-blocked"]
    assert decision["reason"] == "market_settled"

    assert await _buy(executor, "open", ticker="OPEN-GAME") is not None
    assert executor.trading_mode() == "active"
    assert executor.market_block_reason(None) is None
    await executor.ledger.close()


@pytest.mark.asyncio
async def test_entry_queued_before_the_block_is_never_submitted():
    executor = await _blocked_market_executor()
    executor.submissions_enabled = True
    executor.kalshi_client.create_order = AsyncMock()
    await _buy(executor)
    request = executor.order_queue.get_nowait()

    executor.block_market("TEST-MARKET", "market_closed")
    assert await executor._validate_entry_submission(request) == "market_blocked"
    await executor._process_order(request)

    executor.kalshi_client.create_order.assert_not_awaited()
    _assert_released(executor)
    await executor.ledger.close()


@pytest.mark.asyncio
async def test_block_arriving_during_validation_stops_submission():
    executor = await _blocked_market_executor()
    await _buy(executor)
    request = executor.order_queue.get_nowait()

    async def block_during_validation(metadata):
        executor.block_market("TEST-MARKET", "market_deactivated")

    executor.entry_validator = block_during_validation
    assert await executor._validate_entry_submission(request) == "market_blocked"
    await executor.ledger.close()


@pytest.mark.asyncio
async def test_block_during_risk_lock_releases_the_reservation(monkeypatch):
    executor = await _blocked_market_executor()
    reserve = executor.position_manager.reserve_pending_order

    async def reserve_then_block(*args, **kwargs):
        result = await reserve(*args, **kwargs)
        executor.block_market("TEST-MARKET", "market_early_close")
        return result

    monkeypatch.setattr(executor.position_manager, "reserve_pending_order", reserve_then_block)
    assert await _buy(executor) is None
    _assert_released(executor)
    await executor.ledger.close()


@pytest.mark.asyncio
async def test_unblocking_restores_entries_and_status_reports_blocks():
    executor = await _blocked_market_executor()
    executor.block_market("T", "market_deactivated")
    assert (await executor.risk_snapshot())["blocked_markets"] == 1
    # Finished markets stay blocked for entries but are not an open problem.
    for ticker, reason in (("S", "market_settled"), ("D", "market_determined"),
                           ("C", "market_closed"), ("F", "market_finalized")):
        executor.block_market(ticker, reason)
        assert executor.market_block_reason(ticker) == reason
    snapshot = await executor.risk_snapshot()
    assert snapshot["blocked_markets"] == 1 and snapshot["closed_markets"] == 4
    for ticker in ("S", "D", "C", "F"):
        executor.unblock_market(ticker)
    # A paused market elsewhere on Kalshi is not the bot's concern...
    executor.block_market("CRICKET", "market_deactivated")
    executor.followed_market = lambda ticker: ticker == "T"
    assert (await executor.risk_snapshot())["blocked_markets"] == 1
    # ...unless the bot holds a position in it.
    executor.position_manager.positions["CRICKET:yes"] = {"ticker": "CRICKET"}
    assert (await executor.risk_snapshot())["blocked_markets"] == 2
    del executor.position_manager.positions["CRICKET:yes"]
    executor.unblock_market("CRICKET")
    executor.followed_market = None
    executor.unblock_market("T")
    executor.unblock_market("T")
    assert executor.market_block_reason("T") is None
    assert await _buy(executor, ticker="T") is not None
    await executor.ledger.close()


def test_start_paused_reports_paused_until_resumed():
    executor = _bare_executor()
    assert executor.trading_mode() == "active"
    executor.start_paused()
    assert executor.trading_mode() == "paused"
    executor.resume_entries()
    assert executor.trading_mode() == "active"
