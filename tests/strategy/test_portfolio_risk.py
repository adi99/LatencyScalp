"""Portfolio risk limits and fill rollback isolation."""
import asyncio
import time

import pytest

from src.strategy.portfolio_risk import PortfolioRiskEngine
from src.strategy.position_manager import PositionManager
from tests.ledger_stub import LedgerStub
from tests.strategy.executor.reconciliation_helpers import _executor, _fill
from tests.strategy.portfolio_risk_helpers import limits


def proposal(**context):
    return {
        "ticker": "KXNBA-26SEP27-LALBOS-LAL",
        "side": "yes",
        "action": "buy",
        "size": 100,
        "price": 50,
        "risk_context": {
            "sport": "basketball",
            "league": "NBA",
            "event_id": "LALBOS",
            "start_time": time.time() + 1800,
            "strategy_id": "latency_scalp",
            "book_depth_dollars": 100,
            **context,
        },
    }


class TestPortfolioRisk:
    def test_snapshot_reports_dimensions_and_mutually_exclusive_netting(self):
        engine = PortfolioRiskEngine(limits())
        positions = [
            {**proposal(outcome_group="game", outcome="LAL", outcome_count=2), "size": 10, "price": 60},
            {
                **proposal(outcome_group="game", outcome="BOS", outcome_count=2),
                "side": "no", "size": 10, "price": 50,
            },
        ]
        snapshot = engine.snapshot(positions, [], now=time.time())
        assert snapshot["gross"] == 11
        assert snapshot["guaranteed_payout"] == 10
        assert snapshot["netted_loss"] == 1
        assert snapshot["by"]["event"]["LALBOS"]["gross"] == 11
        assert snapshot["by"]["league"]["NBA"]["net"] == 1
        assert snapshot["by"]["start_time"]["0-1h"]["gross"] == 11

    def test_volatility_and_drawdown_reduce_position_size(self):
        engine = PortfolioRiskEngine(limits(max_event_exposure=1000, max_correlated_exposure=1000))
        volatile = engine.assess_entry(
            positions=[], pending_orders=[], proposal=proposal(volatility=0.40), now=100
        )
        assert volatile.approved_size == 50

        engine.record_realized_pnl(100, now=101)
        engine.record_realized_pnl(-50, now=102)
        drawdown = engine.assess_entry(
            positions=[], pending_orders=[], proposal=proposal(volatility=0.10), now=103
        )
        assert drawdown.approved_size == 50

    def test_consecutive_losses_trigger_and_wins_reset_cooldown_counter(self):
        engine = PortfolioRiskEngine(limits(consecutive_loss_limit=2, cooldown_seconds=10))
        engine.record_realized_pnl(-1, now=100)
        engine.record_realized_pnl(-1, now=101)
        blocked = engine.assess_entry(positions=[], pending_orders=[], proposal=proposal(), now=102)
        assert blocked.reason == "consecutive_loss_cooldown"
        assert engine.snapshot([], [], now=102)["cooldown_remaining_seconds"] == 9
        engine.record_realized_pnl(2, now=103)
        assert engine.snapshot([], [], now=112)["consecutive_losses"] == 0

    def test_turnover_fee_strategy_and_exposure_limits_fail_closed(self):
        engine = PortfolioRiskEngine(
            limits(max_turnover=5, max_fee_budget=1), strategy_budgets={"latency_scalp": 4}
        )
        engine.record_fill(3, 0.999, now=100)
        # 0.2c per contract: the 0.1c left in the budget cannot fund even one.
        fee_block = engine.assess_entry(
            positions=[], pending_orders=[],
            proposal=proposal(estimated_fee_per_contract=0.002), now=101,
        )
        assert fee_block.reason == "fee_budget"

        engine = PortfolioRiskEngine(
            limits(max_turnover=5, max_fee_budget=10), strategy_budgets={"latency_scalp": 100}
        )
        engine.record_fill(4, now=100)
        turnover_sized = engine.assess_entry(
            positions=[], pending_orders=[], proposal=proposal(), now=101
        )
        assert turnover_sized.approved_size == 2
        assert engine.snapshot([], [], now=101)["turnover"] == 4

    def test_settlement_unresolved_liquidity_and_concentration_caps(self):
        engine = PortfolioRiskEngine(limits(max_liquidity_adjusted_loss=20))
        shallow = engine.assess_entry(
            positions=[], pending_orders=[],
            proposal=proposal(book_depth_dollars=1, settlement_pending=True, unresolved=True),
        )
        assert 0 < shallow.approved_size < 100

        occupied = [{**proposal(), "size": 180, "price": 50}]
        blocked = engine.assess_entry(
            positions=occupied, pending_orders=[], proposal=proposal()
        )
        assert blocked.reason == "portfolio_limit"

    def test_time_buckets_and_invalid_orders(self):
        now = 1_000_000
        assert PortfolioRiskEngine.start_bucket(None, now) == "unknown"
        assert PortfolioRiskEngine.start_bucket("bad", now) == "unknown"
        assert PortfolioRiskEngine.start_bucket(now - 1, now) == "started"
        assert PortfolioRiskEngine.start_bucket(now + 3601, now) == "1-6h"
        assert PortfolioRiskEngine.start_bucket(now + 21601, now) == "6-24h"
        assert PortfolioRiskEngine.start_bucket(now + 86401, now) == "24h+"
        engine = PortfolioRiskEngine(limits())
        assert engine.assess_entry(
            positions=[], pending_orders=[], proposal={"size": 0, "price": 50}
        ).reason == "invalid_order"

    @pytest.mark.asyncio
    async def test_position_manager_enforces_and_persists_portfolio_context(self):
        engine = PortfolioRiskEngine(limits(max_event_exposure=5, max_correlated_exposure=5))
        manager = PositionManager(100, 100, portfolio_risk=engine)
        approved = await manager.reserve_pending_order(
            client_order_id="order-1", ticker="KXNBA-GAME-LAL", side="yes",
            action="buy", size=50, price=50, edge=0.20,
            risk_context=proposal()["risk_context"],
        )
        assert 0 < approved <= 10
        pending = await manager.get_pending_orders()
        assert pending[0]["risk_context"]["league"] == "NBA"
        snapshot = await manager.get_portfolio_risk_snapshot()
        assert snapshot["by"]["league"]["NBA"]["gross"] > 0

        await manager.mark_market_risk_state(
            "KXNBA-GAME-LAL", settlement_pending=True, unresolved=True
        )
        marked = await manager.get_portfolio_risk_snapshot()
        assert marked["settlement_exposure"] > 0
        assert marked["unresolved_exposure"] > 0

        durable = await manager.export_durable_state()
        restored_engine = PortfolioRiskEngine(limits())
        restored = PositionManager(100, 100, portfolio_risk=restored_engine)
        await restored.restore_durable_state(durable)
        assert (await restored.get_portfolio_risk_snapshot())["gross"] == snapshot["gross"]

    def test_portfolio_rolling_state_round_trips_and_prunes(self):
        engine = PortfolioRiskEngine(limits(turnover_window_seconds=10))
        engine.record_fill(5, 0.5, now=time.time())
        engine.record_realized_pnl(-2, now=time.time())
        state = engine.export_state()
        restored = PortfolioRiskEngine(limits(turnover_window_seconds=10))
        restored.restore_state(state)
        snapshot = restored.snapshot([], [])
        assert snapshot["turnover"] == 5
        assert snapshot["fee_spend"] == 0.5
        assert snapshot["consecutive_losses"] == 1

    @pytest.mark.asyncio
    async def test_pending_fee_budget_survives_restart_and_partial_fill_then_cancel(self):
        manager = PositionManager(1000, 1000, portfolio_risk=PortfolioRiskEngine(limits(max_fee_budget=1)))

        async def reserve(key, size):
            return await manager.reserve_pending_order(
                client_order_id=key, ticker="KXNBA-GAME-A", side="yes", action="buy",
                size=size, price=50, edge=.2,
                risk_context={"estimated_fee_per_contract": .02},
            )

        assert await reserve("first", 50) == 50
        assert await reserve("second", 50) == 0
        saved = await manager.export_durable_state()
        manager = PositionManager(1000, 1000, portfolio_risk=PortfolioRiskEngine(limits(max_fee_budget=1)))
        await manager.restore_durable_state(saved)
        assert await reserve("after-restart", 1) == 0
        await manager.deduct_fees_from_daily_pnl(.4, ticker="KXNBA-GAME-A")
        await manager.release_pending_order("first", filled_size=20)
        snapshot = await manager.get_portfolio_risk_snapshot()
        assert snapshot["fee_spend"] == pytest.approx(.4)
        assert snapshot["fee_reserved"] == pytest.approx(.6)
        assert await reserve("while-pending", 1) == 0
        await manager.release_pending_order("first")
        assert await reserve("after-cancel", 50) == 30

    def test_fee_reservations_include_generator_input_and_exclude_sells(self):
        engine = PortfolioRiskEngine(limits(max_fee_budget=1))
        pending = {**proposal(estimated_fee_per_contract=.02), "size": 40}
        decision = engine.assess_entry(
            positions=[], pending_orders=iter([pending, {**pending, "action": "sell"}]),
            proposal=proposal(estimated_fee_per_contract=.02),
        )
        assert decision.approved_size == 10

    @pytest.mark.asyncio
    async def test_fee_negative_exits_trigger_cooldown_and_net_drawdown(self):
        manager = PositionManager(1000, 1000, portfolio_risk=PortfolioRiskEngine(limits()))
        for _ in range(3):
            await manager.add_position("KXNBA-GAME-A", "yes", 10, 50, .1, entry_fee=.18)
            await manager.deduct_fees_from_daily_pnl(.18, ticker="KXNBA-GAME-A")
            await manager.deduct_fees_from_daily_pnl(.18, ticker="KXNBA-GAME-A")
            await manager.close_position("KXNBA-GAME-A", 51, side="yes", exit_fee=.18)
        snapshot = await manager.get_portfolio_risk_snapshot()
        assert manager.daily_pnl == pytest.approx(-.78)
        assert snapshot["consecutive_losses"] == 3
        assert snapshot["drawdown"] == pytest.approx(.78)
        assert snapshot["cooldown_remaining_seconds"] > 0
        restored = PositionManager(1000, 1000, portfolio_risk=PortfolioRiskEngine(limits()))
        await restored.restore_durable_state(await manager.export_durable_state())
        decision = restored.portfolio_risk.assess_entry(positions=[], pending_orders=[], proposal=proposal())
        assert decision.reason == "consecutive_loss_cooldown"
        assert (await restored.get_portfolio_risk_snapshot())["drawdown"] == pytest.approx(.78)

    @pytest.mark.asyncio
    async def test_partial_exits_allocate_entry_fees_once_and_net_win_resets_streak(self):
        manager = PositionManager(1000, 1000, portfolio_risk=PortfolioRiskEngine(limits()))
        await manager.add_position("KXNBA-GAME-A", "yes", 10, 50, .1, entry_fee=.18)
        await manager.deduct_fees_from_daily_pnl(.18)
        assert (await manager.get_portfolio_risk_snapshot())["drawdown"] == pytest.approx(.18)
        assert (await manager.get_portfolio_risk_snapshot())["consecutive_losses"] == 0
        # 4 shares earn 4c gross but lose 9.2c after 7.2c entry + 6c exit fees.
        await manager.deduct_fees_from_daily_pnl(.06)
        await manager.close_position("KXNBA-GAME-A", 51, size=4, side="yes", exit_fee=.06)
        assert (await manager.get_portfolio_risk_snapshot())["consecutive_losses"] == 1
        assert float((await manager.get_position("KXNBA-GAME-A", "yes"))["remaining_entry_fees"]) == pytest.approx(.108)
        await manager.deduct_fees_from_daily_pnl(.1)
        await manager.close_position("KXNBA-GAME-A", 60, side="yes", exit_fee=.1)
        snapshot = await manager.get_portfolio_risk_snapshot()
        assert snapshot["consecutive_losses"] == 0
        assert snapshot["drawdown"] == 0
        assert manager.portfolio_risk.export_state()["equity"] == pytest.approx(manager.daily_pnl)
        assert manager.daily_pnl == pytest.approx(.30)


class _BlockingLedger(LedgerStub):
    """Holds commit_fill open until released, then fails or succeeds."""

    def __init__(self, *, fail=True, duplicate=False):
        super().__init__()
        self.fail = fail
        self.duplicate = duplicate
        self.started = asyncio.Event()
        self.release = asyncio.Event()
        self.syncs = []

    async def sync_runtime_state(self, runtime_state, order_rows=()):
        self.syncs.append(runtime_state)

    async def commit_fill(self, **kwargs):
        self.started.set()
        await self.release.wait()
        if self.fail:
            raise RuntimeError("database unavailable")
        if self.duplicate:
            return False
        return await super().commit_fill(**kwargs)


async def _admit_order(e, client_order_id, ticker="OTHER", size=4, price=30):
    """Do what execute_trade does to admit an order while a fill is in flight."""
    approved = await e.position_manager.reserve_pending_order(
        client_order_id=client_order_id, ticker=ticker, side="yes",
        action="buy", size=size, price=price, edge=.2,
    )
    assert approved == size
    e.pending_client_order_ids[client_order_id] = (time.time(), 0)
    e._store_order_metadata(client_order_id, {
        "client_order_id": client_order_id, "order_id": None, "ticker": ticker,
        "side": "yes", "action": "buy", "price": price, "quantity": size,
        "filled_size": 0, "fees_paid": 0.0,
    })


async def _run_fill_with_concurrent_work(e, fill, concurrent):
    fill_task = asyncio.create_task(e.handle_fill_update(fill))
    await e.ledger.started.wait()
    await concurrent()
    e.ledger.release.set()
    return await asyncio.gather(fill_task, return_exceptions=True)


class TestFillRollbackIsolation:
    """A failed fill commit must undo only that fill, not concurrent order admission."""

    @pytest.mark.asyncio
    async def test_failed_buy_fill_keeps_reservation_admitted_during_commit(self):
        e, _monitor, metadata = await _executor()
        e.ledger = _BlockingLedger()

        result = await _run_fill_with_concurrent_work(
            e, _fill(metadata, size=5), lambda: _admit_order(e, "concurrent-1"),
        )

        assert isinstance(result[0], RuntimeError)
        pending = e.position_manager.pending_orders
        # The order admitted by another task survives with its risk reservation,
        # duplicate-tracking entry, and metadata.
        assert pending["concurrent-1"]["size"] == 4
        assert "concurrent-1" in e.pending_client_order_ids
        assert e.trade_metadata["concurrent-1"]["ticker"] == "OTHER"
        # The failed fill's own effects are fully undone.
        assert pending["client-1"]["size"] == 10
        assert "TEST:yes" not in e.position_manager.positions
        assert e.position_manager.daily_trades == 0
        assert e.position_manager.trades == []
        assert metadata["filled_size"] == 0
        assert "fill-1" not in e.processed_fill_ids
        assert "fill-1" not in e._fill_effect_states

    @pytest.mark.asyncio
    @pytest.mark.parametrize("action", ["buy", "sell"])
    async def test_cash_changes_roll_back_with_failed_fill_and_apply_once_on_retry(self, action):
        e, _monitor, metadata = await _executor(action)
        pm = e.position_manager
        pm.set_venue_cash({"kalshi": 10.0})
        before = pm._venue_cash_available_unlocked("kalshi")
        fill = {**_fill(metadata, size=5), "fee_cost": "0.09"}
        e.ledger = _BlockingLedger()

        async def nothing():
            return None

        result = await _run_fill_with_concurrent_work(e, fill, nothing)
        assert isinstance(result[0], RuntimeError)
        assert pm._venue_cash_available_unlocked("kalshi") == before
        e.ledger.fail = False
        await e.handle_fill_update(fill)
        # Buys release the estimated fee on the filled quantity and debit the actual fee.
        # Sells credit the proceeds and debit the actual fee.
        expected = before - .09 + (2.5 if action == "sell" else 5 * .07 * .5 * .5)
        assert pm._venue_cash_available_unlocked("kalshi") == pytest.approx(expected)
        await e.handle_fill_update(fill)
        assert pm._venue_cash_available_unlocked("kalshi") == pytest.approx(expected)

    @pytest.mark.asyncio
    async def test_net_loss_risk_state_rolls_back_then_counts_retry_once(self):
        from src.strategy.portfolio_risk import PortfolioRiskEngine

        e, _monitor, metadata = await _executor("sell")
        pm = e.position_manager
        pm.portfolio_risk = PortfolioRiskEngine(limits())
        pm.positions["TEST:yes"]["remaining_entry_fees"] = "0.18"
        await pm.deduct_fees_from_daily_pnl(.18, ticker="TEST")
        before = pm.portfolio_risk.export_state()
        fill = {**_fill(metadata, size=10), "yes_price_dollars": "0.5100", "fee_cost": "0.18"}
        e.ledger = _BlockingLedger()

        async def nothing():
            return None

        result = await _run_fill_with_concurrent_work(e, fill, nothing)
        assert isinstance(result[0], RuntimeError)
        assert pm.portfolio_risk.export_state() == before
        e.ledger.fail = False
        await e.handle_fill_update(fill)
        await e.handle_fill_update(fill)
        snapshot = await pm.get_portfolio_risk_snapshot()
        assert snapshot["consecutive_losses"] == 1
        assert snapshot["drawdown"] == pytest.approx(.26)
        assert snapshot["fee_spend"] == pytest.approx(.36)
        assert pm.daily_pnl == pytest.approx(-.26)

    @pytest.mark.asyncio
    async def test_failed_fill_does_not_resurrect_reservation_released_during_commit(self):
        e, _monitor, metadata = await _executor()
        await _admit_order(e, "released-1")
        e.ledger = _BlockingLedger()

        async def release_other():
            await e.position_manager.release_pending_order("released-1")
            e.pending_client_order_ids.pop("released-1", None)
            e._remove_order_metadata("released-1")

        await _run_fill_with_concurrent_work(e, _fill(metadata, size=5), release_other)

        # Resurrecting it would leak capacity forever: nothing tracks it anymore.
        assert "released-1" not in e.position_manager.pending_orders
        assert "released-1" not in e.pending_client_order_ids
        assert "released-1" not in e.trade_metadata
        assert e.position_manager.pending_orders["client-1"]["size"] == 10

    @pytest.mark.asyncio
    async def test_rollback_restores_order_metadata_in_place(self):
        e, _monitor, metadata = await _executor()
        e.ledger = _BlockingLedger()

        async def nothing():
            return None

        await _run_fill_with_concurrent_work(e, _fill(metadata, size=10), nothing)

        # Other tasks hold references to this dict; it must be the same object,
        # restored to its pre-fill contents, and still linked by exchange order id.
        assert e.trade_metadata["client-1"] is metadata
        assert e.order_metadata_by_order_id["exchange-1"] is metadata
        assert metadata["filled_size"] == 0
        assert metadata["fees_paid"] == 0.0
        assert "fill_fee_details" not in metadata
        assert "client-1" in e.pending_client_order_ids

    @pytest.mark.asyncio
    @pytest.mark.parametrize("side", ["yes", "no"])
    async def test_failed_exit_fill_restores_position_and_entry_metadata(self, side):
        e, monitor, sell = await _executor("sell", side)
        position_key = f"TEST:{side}"
        e.position_manager.positions[position_key]["client_order_id"] = "entry"
        entry = dict(client_order_id="entry", fees_paid=.20, filled_size=10)
        e.trade_metadata["entry"] = entry
        e.ledger = _BlockingLedger()

        result = await _run_fill_with_concurrent_work(
            e, _fill(sell, size=10), lambda: _admit_order(e, "concurrent-1"),
        )

        assert isinstance(result[0], RuntimeError)
        assert e.position_manager.positions[position_key]["size"] == 10
        assert e.position_manager.daily_pnl == 0
        # Closing the position removes the entry metadata; rollback restores it.
        assert e.trade_metadata["entry"] is entry
        assert entry["fees_paid"] == pytest.approx(.20)
        assert e.position_manager.pending_orders["client-1"]["size"] == 10
        assert e.position_manager.pending_orders["concurrent-1"]["size"] == 4

    @pytest.mark.asyncio
    async def test_duplicate_commit_rolls_back_but_keeps_concurrent_reservation(self):
        e, _monitor, metadata = await _executor()
        e.ledger = _BlockingLedger(fail=False, duplicate=True)

        await _run_fill_with_concurrent_work(
            e, _fill(metadata, size=5), lambda: _admit_order(e, "concurrent-1"),
        )

        assert "TEST:yes" not in e.position_manager.positions
        assert "fill-1" in e.processed_fill_ids
        assert e.position_manager.pending_orders["concurrent-1"]["size"] == 4

    @pytest.mark.asyncio
    async def test_terminal_cleanup_waits_for_a_durable_fill(self):
        e, _monitor, metadata = await _executor()
        metadata["terminal_status"] = "canceled"
        metadata["terminal_fill_count"] = 5
        e.ledger = _BlockingLedger()

        async def nothing():
            return None

        await _run_fill_with_concurrent_work(e, _fill(metadata, size=5), nothing)

        # A failed commit must not have released the reservation or persisted a
        # snapshot containing the uncommitted fill.
        assert e.ledger.syncs == []
        assert e.position_manager.pending_orders["client-1"]["size"] == 10
        assert not metadata.get("terminal_reconciled")

        # Once the same fill commits, terminal cleanup releases the remainder.
        e.ledger = _BlockingLedger(fail=False)
        e.ledger.release.set()
        await e.handle_fill_update(_fill(metadata, size=5))
        assert metadata["terminal_reconciled"] is True
        assert "client-1" not in e.position_manager.pending_orders
        assert e.position_manager.positions["TEST:yes"]["size"] == 5
        assert len(e.ledger.syncs) == 1
