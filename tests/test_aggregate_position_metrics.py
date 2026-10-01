"""Multiple entry orders must share one position's fees and exit metrics."""
from unittest.mock import AsyncMock

import pytest

from src.storage.ledger import TransactionalLedger
from src.strategy.position_manager import PositionManager
from src.utils.metrics_tracker import MetricsTracker
from tests.test_terminal_order_reconciliation import _executor, _fill


async def setup():
    e, monitor, first = await _executor()
    e.ledger = TransactionalLedger('sqlite+aiosqlite:///:memory:')
    await e.ledger.initialize()
    e.metrics_tracker = MetricsTracker('.aggregate-test-unused.json')
    e.metrics_tracker._maybe_write = AsyncMock()
    return e, monitor, first


async def fill_order(e, monitor, key, action, size, price=50, fee='.10'):
    m = dict(client_order_id=key, order_id=key, ticker='TEST', side='yes',
             action=action, price=price, quantity=size, filled_size=0, fees_paid=0.,
             pinnacle_price=.70, edge=.2, exit_monitor=monitor)
    e._store_order_metadata(key, m)
    e.order_metadata_by_order_id[key] = m
    fill = _fill(m, trade_id='fill-' + key, size=size)
    fill.update(order_id=key, yes_price_dollars=str(price / 100), fee_cost=fee)
    await e.handle_fill_update(fill)
    await e.handle_fill_update(fill)


@pytest.mark.asyncio
async def test_two_entries_full_exit_accounts_for_all_fees_and_closes_metrics():
    e, monitor, _ = await setup()
    try:
        await fill_order(e, monitor, 'entry-a', 'buy', 5)
        await fill_order(e, monitor, 'entry-b', 'buy', 5)
        assert list(e.metrics_tracker.open_trades) == ['entry-a']
        await fill_order(e, monitor, 'exit', 'sell', 10, fee='.20')
        assert not e.metrics_tracker.open_trades
        assert not await e.position_manager.get_all_positions()
        assert sum(t.pnl for t in e.metrics_tracker.trades) == pytest.approx(-.40)
        assert e.position_manager.daily_pnl == pytest.approx(-.40)
    finally:
        await e.ledger.close()


@pytest.mark.asyncio
async def test_partial_exit_additional_entry_and_durable_fee_recovery():
    e, monitor, _ = await setup()
    try:
        await fill_order(e, monitor, 'entry-a', 'buy', 5, price=40)
        await fill_order(e, monitor, 'entry-b', 'buy', 5, price=60)
        await fill_order(e, monitor, 'exit-a', 'sell', 5, fee='.10')
        state = await e.ledger.load_runtime_state()
        restored = PositionManager(100, 1000, 300)
        await restored.restore_durable_state(state)
        e.position_manager = restored
        monitor.position_manager = restored
        position = await restored.get_position('TEST', 'yes')
        assert float(position['remaining_entry_fees']) == pytest.approx(.10)
        await fill_order(e, monitor, 'entry-c', 'buy', 5, price=40)
        await fill_order(e, monitor, 'exit-b', 'sell', 10, price=50, fee='.20')
        assert not e.metrics_tracker.open_trades
        assert sum(t.fees_paid for t in e.metrics_tracker.trades) == pytest.approx(.60)
        assert sum(t.pnl for t in e.metrics_tracker.trades) == pytest.approx(-.10)
        assert e.position_manager.daily_pnl == pytest.approx(-.10)
    finally:
        await e.ledger.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('action', ['buy', 'sell'])
async def test_failed_fill_restores_aggregate_metrics_and_fees(action):
    e, monitor, _ = await setup()
    try:
        await fill_order(e, monitor, 'entry-a', 'buy', 5)
        original = e.ledger.commit_fill
        e.ledger.commit_fill = AsyncMock(side_effect=RuntimeError('commit failed'))
        with pytest.raises(RuntimeError):
            await fill_order(e, monitor, 'failed', action, 2)
        assert e.metrics_tracker.open_trades['entry-a'].quantity == 5
        assert len(e.metrics_tracker.trades) == 0
        assert float((await e.position_manager.get_position('TEST', 'yes'))['remaining_entry_fees']) == pytest.approx(.10)
        e.ledger.commit_fill = original
        m = e.trade_metadata['failed']
        fill = _fill(m, trade_id='fill-failed', size=2)
        fill.update(order_id='failed', fee_cost='.10')
        await e.handle_fill_update(fill)
        assert e.metrics_tracker.open_trades['entry-a'].quantity == (7 if action == 'buy' else 3)
    finally:
        await e.ledger.close()
