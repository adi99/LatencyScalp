"""A failed fill commit must undo only that fill, not concurrent order admission."""

import asyncio
import time

import pytest

from tests.ledger_stub import LedgerStub
from tests.test_terminal_order_reconciliation import _executor, _fill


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


@pytest.mark.asyncio
async def test_failed_buy_fill_keeps_reservation_admitted_during_commit():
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
async def test_cash_changes_roll_back_with_failed_fill_and_apply_once_on_retry(action):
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
    # Buy principal replaces its reservation; sells credit actual proceeds.
    expected = before - .09 + (2.5 if action == "sell" else 0)
    assert pm._venue_cash_available_unlocked("kalshi") == pytest.approx(expected)
    await e.handle_fill_update(fill)
    assert pm._venue_cash_available_unlocked("kalshi") == pytest.approx(expected)


@pytest.mark.asyncio
async def test_net_loss_risk_state_rolls_back_then_counts_retry_once():
    from src.strategy.portfolio_risk import PortfolioRiskEngine
    from tests.test_portfolio_risk import limits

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
async def test_failed_fill_does_not_resurrect_reservation_released_during_commit():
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
async def test_rollback_restores_order_metadata_in_place():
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
async def test_failed_exit_fill_restores_position_and_entry_metadata(side):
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
async def test_duplicate_commit_rolls_back_but_keeps_concurrent_reservation():
    e, _monitor, metadata = await _executor()
    e.ledger = _BlockingLedger(fail=False, duplicate=True)

    await _run_fill_with_concurrent_work(
        e, _fill(metadata, size=5), lambda: _admit_order(e, "concurrent-1"),
    )

    assert "TEST:yes" not in e.position_manager.positions
    assert "fill-1" in e.processed_fill_ids
    assert e.position_manager.pending_orders["concurrent-1"]["size"] == 4


@pytest.mark.asyncio
async def test_terminal_cleanup_waits_for_a_durable_fill():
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
